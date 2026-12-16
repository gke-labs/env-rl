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

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/benchmarking/schema"
	"github.com/agent-substrate/env/internal/benchmarking/swebench"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"pgregory.net/rapid"
)

func TestResolveAuthToken(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "token")
	if err := os.WriteFile(file, []byte("  from-file\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	empty := filepath.Join(dir, "empty")
	if err := os.WriteFile(empty, []byte(" \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	env := func(v string) func(string) string {
		return func(k string) string {
			if k == authTokenEnv {
				return v
			}
			return ""
		}
	}
	for _, tc := range []struct {
		name, file, env, want, err string
	}{
		{name: "none", want: ""},
		{name: "env", env: " from-env ", want: "from-env"},
		{name: "file wins over env", file: file, env: "from-env", want: "from-file"},
		{name: "empty file", file: empty, err: "is empty"},
		{name: "missing file", file: filepath.Join(dir, "nope"), err: "reading -auth-token-file"},
	} {
		got, err := resolveAuthToken(tc.file, env(tc.env))
		if tc.err != "" {
			if err == nil || !strings.Contains(err.Error(), tc.err) {
				t.Errorf("%s: err = %v, want %q", tc.name, err, tc.err)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Errorf("%s: got %q, %v; want %q", tc.name, got, err, tc.want)
		}
	}
}

func TestLeadingFiles(t *testing.T) {
	for _, tc := range []struct {
		args, files, rest []string
	}{
		{nil, nil, nil},
		{[]string{"a.jsonl"}, []string{"a.jsonl"}, nil},
		{[]string{"a.jsonl", "b.jsonl", "-json", "o.json"}, []string{"a.jsonl", "b.jsonl"}, []string{"-json", "o.json"}},
		{[]string{"-json", "o.json", "a.jsonl"}, nil, []string{"-json", "o.json", "a.jsonl"}},
	} {
		files, rest := leadingFiles(tc.args)
		if len(files) == 0 {
			files = nil
		}
		if len(rest) == 0 {
			rest = nil
		}
		if !reflect.DeepEqual(files, tc.files) || !reflect.DeepEqual(rest, tc.rest) {
			t.Errorf("leadingFiles(%q) = %q, %q; want %q, %q", tc.args, files, rest, tc.files, tc.rest)
		}
	}
}

func TestReportCmdRejectsFilesAfterFlags(t *testing.T) {
	err := reportCmd([]string{"a.jsonl", "-json", "o.json", "b.jsonl"}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "before the flags") || !strings.Contains(err.Error(), "b.jsonl") {
		t.Fatalf("err = %v, want the files-before-flags error naming b.jsonl", err)
	}
}

type e2eFakeBackend struct{}

func (e2eFakeBackend) Create(_ context.Context, id, _ string) (swebench.Sandbox, error) {
	return e2eFakeSandbox{id: id}, nil
}

func (e2eFakeBackend) Delete(_ context.Context, _ string) error { return nil }

type e2eFakeSandbox struct {
	id string
}

func (s e2eFakeSandbox) Run(_ context.Context, command string, _ time.Duration) (swebench.Result, error) {
	if strings.Contains(command, "/tmp/grade.py") {
		return swebench.Result{
			ExitCode: 0,
			Stdout:   `{"valid":true,"resolved":true,"f2p":"1/1","p2p":"2/2"}` + "\n",
		}, nil
	}
	if strings.HasPrefix(command, "echo ") {
		return swebench.Result{
			ExitCode: 0,
			Stdout:   strings.TrimPrefix(command, "echo ") + "\n",
		}, nil
	}
	return swebench.Result{ExitCode: 0, Stdout: "ok\n"}, nil
}

func (e2eFakeSandbox) WriteFile(_ context.Context, _ string, _ []byte, _ fs.FileMode) error {
	return nil
}

func (e2eFakeSandbox) Suspend(_ context.Context) error { return nil }
func (e2eFakeSandbox) Delete(_ context.Context) error  { return nil }

func TestEndToEndSWEBenchAndCommandDatasets(t *testing.T) {
	const digest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	dir := t.TempDir()

	testBackendOverride = e2eFakeBackend{}
	t.Cleanup(func() { testBackendOverride = nil })

	// 1. End-to-end SWE-bench manifest run + report.
	sweManifest := filepath.Join(dir, "swebench.jsonl")
	sweRows := strings.Join([]string{
		`{"instance_id":"astropy__astropy-1","repo":"astropy/astropy","image":"reg/swe@` + digest + `","patch":"diff","eval_script":"#!/bin/sh\nexit 0","log_parser":"parse_log_pytest"}`,
		`{"instance_id":"django__django-2","repo":"django/django","image":"reg/swe@` + digest + `","patch":"diff","eval_script":"#!/bin/sh\nexit 0","log_parser":"parse_log_django"}`,
	}, "\n") + "\n"
	if err := os.WriteFile(sweManifest, []byte(sweRows), 0o644); err != nil {
		t.Fatal(err)
	}
	sweEvents := filepath.Join(dir, "swe-events.jsonl")
	sweSummary := filepath.Join(dir, "swe-summary.json")
	if err := runCmd([]string{
		"-dataset", sweManifest,
		"-mode", "eval",
		"-width", "2",
		"-run-id", "swe-e2e",
		"-out", sweEvents,
	}); err != nil {
		t.Fatalf("runCmd(swebench): %v", err)
	}
	if err := reportCmd([]string{sweEvents, "-json", sweSummary}); err != nil {
		t.Fatalf("reportCmd(swebench): %v", err)
	}
	repSWE, err := summarizeFile(sweEvents)
	if err != nil {
		t.Fatalf("summarizeFile(sweEvents): %v", err)
	}
	if repSWE.Tasks != 2 || repSWE.Failed != 0 || repSWE.Rewarded != 2 || repSWE.RewardRate != 1.0 {
		t.Fatalf("unexpected SWE-bench report: %+v", repSWE)
	}

	// 2. End-to-end Command manifest run + report.
	cmdManifest := filepath.Join(dir, "command.jsonl")
	cmdRows := strings.Join([]string{
		`{"kind":"command","instance_id":"cmd-alpha","image":"reg/cmd@` + digest + `","command":"echo alpha-ok","setup_command":"mkdir -p /tmp/work","reset_command":"rm -rf /tmp/work/*","expected_stdout":"alpha-ok","expected_exit_code":0}`,
		`{"kind":"command","instance_id":"cmd-beta","image":"reg/cmd@` + digest + `","command":"echo beta-ok","expected_stdout":"beta-ok","expected_exit_code":0}`,
	}, "\n") + "\n"
	if err := os.WriteFile(cmdManifest, []byte(cmdRows), 0o644); err != nil {
		t.Fatal(err)
	}
	cmdEvents := filepath.Join(dir, "cmd-events.jsonl")
	cmdSummary := filepath.Join(dir, "cmd-summary.json")
	if err := runCmd([]string{
		"-dataset", cmdManifest,
		"-mode", "steps",
		"-rollouts", "1",
		"-steps", "2",
		"-park", "suspend",
		"-width", "2",
		"-run-id", "cmd-e2e",
		"-out", cmdEvents,
	}); err != nil {
		t.Fatalf("runCmd(command): %v", err)
	}
	if err := reportCmd([]string{cmdEvents, "-json", cmdSummary}); err != nil {
		t.Fatalf("reportCmd(command): %v", err)
	}
	repCmd, err := summarizeFile(cmdEvents)
	if err != nil {
		t.Fatalf("summarizeFile(cmdEvents): %v", err)
	}
	if repCmd.Tasks != 4 || repCmd.Failed != 0 || repCmd.Rewarded != 4 || repCmd.RewardRate != 1.0 {
		t.Fatalf("unexpected Command report: %+v", repCmd)
	}

	// 3. End-to-end resolve + scheduled WorkingSet run + report.
	schedPath := filepath.Join(dir, "schedule.json")
	if err := resolveCmd([]string{
		"-dataset", cmdManifest,
		"-steps", "3",
		"-tasks-per-step", "1",
		"-group-size", "2",
		"-park", "suspend-async",
		"-seed", "42",
		"-run-id", "sched-e2e",
		"-out", schedPath,
	}); err != nil {
		t.Fatalf("resolveCmd: %v", err)
	}
	schedEvents := filepath.Join(dir, "sched-events.jsonl")
	if err := runCmd([]string{
		"-dataset", cmdManifest,
		"-mode", "steps",
		"-schedule", schedPath,
		"-park", "suspend-async",
		"-step-pause", "5ms",
		"-prefetch",
		"-width", "2",
		"-run-id", "sched-e2e",
		"-out", schedEvents,
	}); err != nil {
		t.Fatalf("runCmd(schedule): %v", err)
	}
	repSched, err := summarizeFile(schedEvents)
	if err != nil {
		t.Fatalf("summarizeFile(schedEvents): %v", err)
	}
	if repSched.Tasks != 6 || repSched.Failed != 0 || repSched.Rewarded != 6 {
		t.Fatalf("unexpected scheduled report: %+v", repSched)
	}
	if repSched.WorkingSetHitRate <= 0 || repSched.Created == 0 || repSched.Reused == 0 {
		t.Fatalf("expected non-zero working-set hit rate and reuse in scheduled report: %+v", repSched)
	}

	// 4. Verify -backend and -access flags in runCmd.
	for _, tc := range []struct {
		backend, access string
		wantErr         bool
	}{
		{backend: "substrate", access: "ate-env-api", wantErr: false},
		{backend: "substrate", access: "direct", wantErr: false},
		{backend: "agent-sandbox", access: "sdk", wantErr: false},
		{backend: "bogus", access: "ate-env-api", wantErr: true},
		{backend: "substrate", access: "bogus", wantErr: true},
	} {
		err := runCmd([]string{
			"-dataset", cmdManifest,
			"-backend", tc.backend,
			"-access", tc.access,
			"-dry-run",
		})
		if (err != nil) != tc.wantErr {
			t.Fatalf("runCmd(-backend=%s -access=%s) err = %v, wantErr = %v", tc.backend, tc.access, err, tc.wantErr)
		}
	}
}

// SL-16 (docs/plans/swebench-loader/acceptance-criteria.md): render-plan and
// run refuse a selection that mixes command and SWE-bench rows under the
// default -trajectory, even when the first row is a SWE-bench row.
func TestSL16MixedKindsRefusedWithDefaultTrajectory(t *testing.T) {
	const digest = "sha256:" + "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	dir := t.TempDir()
	manifest := filepath.Join(dir, "mixed.jsonl")
	if err := os.WriteFile(manifest, []byte(strings.Join([]string{
		`{"instance_id":"astropy__astropy-1","repo":"astropy/astropy","image":"reg/swe@` + digest + `","patch":"diff","eval_script":"#!/bin/sh\nexit 0","log_parser":"parse_log_pytest"}`,
		`{"kind":"command","instance_id":"cmd-alpha","image":"reg/cmd@` + digest + `","command":"echo alpha-ok","expected_stdout":"alpha-ok"}`,
	}, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for name, run := range map[string]func() error{
		"render-plan": func() error {
			return renderPlanCmd([]string{"-dataset", manifest, "-out", filepath.Join(dir, "plan.json")})
		},
		"run": func() error { return runCmd([]string{"-dataset", manifest, "-dry-run"}) },
	} {
		err := run()
		if err == nil || !strings.Contains(err.Error(), "cmd-alpha") || !strings.Contains(err.Error(), "astropy__astropy-1") {
			t.Errorf("%s: err = %v, want a mixed-kind refusal naming both instances", name, err)
		}
	}
}

func TestLabelFlags(t *testing.T) {
	l := labelFlags{}
	for _, v := range []string{"cluster=east", "note=a=b", "empty="} {
		if err := l.Set(v); err != nil {
			t.Fatalf("Set(%q): %v", v, err)
		}
	}
	if l["cluster"] != "east" || l["note"] != "a=b" || l["empty"] != "" {
		t.Fatalf("labels = %v", l)
	}
	for _, bad := range []string{"cluster=west", "novalue", "=x", "tab=a\tb", "nl=a\nb"} {
		if err := l.Set(bad); err == nil {
			t.Errorf("Set(%q) must fail", bad)
		}
	}
	if got := l.String(); got != "cluster=east,empty=,note=a=b" {
		t.Fatalf("String() = %q", got)
	}
}

func TestReportCmdArmsRejectPositionalFiles(t *testing.T) {
	err := reportCmd([]string{"a.jsonl", "-arm", "pull=p.jsonl"}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "inside an -arm value") {
		t.Fatalf("err = %v, want the arm-and-files error", err)
	}
	err = reportCmd([]string{"-arm", "pull=p.jsonl", "-top", "3"}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "not -arm") {
		t.Fatalf("err = %v, want the one-file flags error", err)
	}
	err = reportCmd([]string{"a.jsonl", "-top", "-3"}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "-top wants 0 or more") {
		t.Fatalf("err = %v, want the negative -top error", err)
	}
}

func TestArmFlags(t *testing.T) {
	var a armFlags
	for _, v := range []string{"stream=s1.jsonl, s2.jsonl", "pull=p.jsonl"} {
		if err := a.Set(v); err != nil {
			t.Fatalf("Set(%q): %v", v, err)
		}
	}
	// Flag order is column order: the arm given first comes first.
	if len(a) != 2 || a[0].name != "stream" || strings.Join(a[0].files, "+") != "s1.jsonl+s2.jsonl" || a[1].name != "pull" {
		t.Fatalf("arms = %+v", a)
	}
	if got := a.String(); got != "stream=s1.jsonl,s2.jsonl pull=p.jsonl" {
		t.Fatalf("String() = %q", got)
	}
	for _, tc := range []struct{ v, err string }{
		{"pull=x.jsonl", "given twice"},
		{"nofile", "want NAME=FILE[,FILE...]"},
		{"empty=", "want NAME=FILE[,FILE...]"},
		{"=x.jsonl", "want NAME=FILE[,FILE...]"},
		{"gap=a.jsonl,,b.jsonl", "empty file name"},
		{"dup=a.jsonl,a.jsonl", "a.jsonl is given twice"},
	} {
		if err := a.Set(tc.v); err == nil || !strings.Contains(err.Error(), tc.err) {
			t.Errorf("Set(%q): err = %v, want %q", tc.v, err, tc.err)
		}
	}
}

// writeEvents writes a complete run: one create and its run event.
func writeEvents(t *testing.T, dir, name, runID string, createMS float64, labels map[string]string) string {
	t.Helper()
	var buf bytes.Buffer
	for _, e := range []swebench.Event{
		{RunID: runID, Event: swebench.EventCreate, DurMS: createMS, OK: true},
		{RunID: runID, Event: swebench.EventRun, Name: "eval", DurMS: 1000, OK: true, Count: 1, Labels: labels},
	} {
		b, err := json.Marshal(e)
		if err != nil {
			t.Fatal(err)
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestReportArms(t *testing.T) {
	dir := t.TempDir()
	a := writeEvents(t, dir, "a.jsonl", "r1", 100, map[string]string{"mode": "eval", "width": "2", "commit": "aaa"})
	b := writeEvents(t, dir, "b.jsonl", "r2", 300, map[string]string{"mode": "eval", "width": "2", "commit": "bbb"})
	c := writeEvents(t, dir, "c.jsonl", "r3", 50, map[string]string{"mode": "eval", "width": "2"})
	wide := writeEvents(t, dir, "wide.jsonl", "r4", 50, map[string]string{"mode": "eval", "width": "3"})
	out := filepath.Join(dir, "arms.json")

	var text bytes.Buffer
	if err := reportCmd([]string{"-arm", "pull=" + a + "," + b, "-arm", "stream=" + c, "-json", out}, &text); err != nil {
		t.Fatal(err)
	}
	flat := strings.Join(strings.Fields(text.String()), " ")
	// Columns in flag order; pull pools two reps: n=2, the median run, the
	// mixed commit shown as such.
	for _, want := range []string{"run pull stream", "reps 2 1", "create 100/300 n=2 50/50 n=1", "commit aaa|bbb -", "width 2 2"} {
		if !strings.Contains(flat, want) {
			t.Errorf("comparison lacks %q:\n%s", want, text.String())
		}
	}
	raw, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	var reps []swebench.Report
	if err := json.Unmarshal(raw, &reps); err != nil {
		t.Fatal(err)
	}
	if len(reps) != 2 || reps[0].RunID != "pull" || reps[0].Reps != 2 || strings.Join(reps[0].Runs, ",") != "r1,r2" || reps[1].RunID != "stream" || reps[1].Reps != 1 {
		t.Fatalf("-json: %+v", reps)
	}

	for _, tc := range []struct {
		name string
		args []string
		err  string
	}{
		{"missing file", []string{"-arm", "pull=" + filepath.Join(dir, "nope.jsonl")}, "arm pull"},
		{"empty arm", []string{"-arm", "pull="}, "want NAME=FILE[,FILE...]"},
		{"file twice", []string{"-arm", "pull=" + a + "," + a}, "is given twice"},
		{"other workload", []string{"-arm", "pull=" + a + "," + wide}, "differs from rep 1 in width"},
		{"run in two arms", []string{"-arm", "pull=" + a + "," + b, "-arm", "again=" + a}, "run r1 is in arms pull and again"},
	} {
		if err := reportCmd(tc.args, io.Discard); err == nil || !strings.Contains(err.Error(), tc.err) {
			t.Errorf("%s: err = %v, want %q", tc.name, err, tc.err)
		}
	}
}

func TestOwnLabels(t *testing.T) {
	l := ownLabels("https://host/bucket/swebench.jsonl?X-Goog-Signature=secret", 4, 200, "base", "lists/offline.txt", "plans/image-placement.json", []string{"x", "y"}, []string{"a", "b"}, map[string]string{"READ_FILES": "10"})
	want := map[string]string{"dataset": "swebench.jsonl", "connections": "4", "delete_rate": "200", "base_template": "base",
		"exclude_file": "offline.txt@" + idsDigest([]string{"x", "y"}), "instances": "2@" + idsDigest([]string{"a", "b"}), "set.READ_FILES": "10",
		"placement": "image-placement.json"}
	if !reflect.DeepEqual(l, want) {
		t.Fatalf("labels = %v, want %v", l, want)
	}
	// The digest tells two lists of one length apart and ignores their order.
	if idsDigest([]string{"a", "b"}) != idsDigest([]string{"b", "a"}) || idsDigest([]string{"a", "b"}) == idsDigest([]string{"a", "c"}) || len(idsDigest(nil)) != 8 {
		t.Errorf("idsDigest: %s %s %s", idsDigest([]string{"a", "b"}), idsDigest([]string{"b", "a"}), idsDigest([]string{"a", "c"}))
	}
	for k := range l {
		if !slices.Contains(swebench.LoaderLabelKeys, k) && !strings.HasPrefix(k, "set.") {
			t.Errorf("label %s is not in LoaderLabelKeys, so report -arm would not compare it", k)
		}
	}
	l = ownLabels("data/swebench.jsonl", 1, 0, "t", "", "", nil, nil, nil)
	if _, ok := l["exclude_file"]; ok || l["dataset"] != "swebench.jsonl" || len(l) != 4 {
		t.Fatalf("labels without an exclude file or instances = %v", l)
	}
	// The cap is recorded as given, 0 for none, so a capped and an uncapped
	// run do not pool as one workload; a negative value is no cap too.
	for in, want := range map[float64]string{0: "0", 12.5: "12.5", -1: "0"} {
		if got := ownLabels("d.jsonl", 1, in, "t", "", "", nil, nil, nil)["delete_rate"]; got != want {
			t.Errorf("delete_rate for %v = %q, want %q", in, got, want)
		}
	}
}

func TestAssetsCmd(t *testing.T) {
	var out bytes.Buffer
	if err := assetsCmd([]string{"../../../internal/benchmarking/swebench/trajectories/swebench-gold.yaml"}, &out); err != nil || out.String() != "swebench-grade.py\n" {
		t.Fatalf("trajectory-assets: %q, %v", out.String(), err)
	}
	if err := assetsCmd(nil, io.Discard); err == nil {
		t.Fatal("trajectory-assets without a file must fail")
	}
}

func TestCLIReportFlagsValidateCompareAndStats(t *testing.T) {
	dir := t.TempDir()
	rewardOne := 1
	ts := time.Date(2026, 10, 22, 1, 20, 1, 0, time.UTC)

	rec0, err := swebench.NewShardRecorder(dir, "cli-run-1", "worker-0")
	if err != nil {
		t.Fatalf("NewShardRecorder 0: %v", err)
	}
	rec0.Record(swebench.Event{Time: ts, Event: swebench.EventPrewarm, DurMS: 100, OK: true})
	rec0.Record(swebench.Event{Time: ts, Event: swebench.EventCreate, Step: 1, Task: 0, DurMS: 50, OK: true})
	rec0.Record(swebench.Event{Time: ts, Event: swebench.EventTTFI, Step: 1, Task: 0, DurMS: 200, OK: true})
	rec0.Record(swebench.Event{Time: ts, Event: swebench.EventTask, Step: 1, Task: 0, DurMS: 1000, OK: true, Reward: &rewardOne})
	_ = rec0.Close()

	rec1, err := swebench.NewShardRecorder(dir, "cli-run-1", "worker-1")
	if err != nil {
		t.Fatalf("NewShardRecorder 1: %v", err)
	}
	rec1.Record(swebench.Event{Time: ts.Add(time.Second), Event: swebench.EventCreate, Step: 1, Task: 1, DurMS: 70, OK: true})
	rec1.Record(swebench.Event{Time: ts.Add(time.Second), Event: swebench.EventTTFI, Step: 1, Task: 1, DurMS: 400, OK: true})
	rec1.Record(swebench.Event{Time: ts.Add(time.Second), Event: swebench.EventTask, Step: 1, Task: 1, DurMS: 1400, OK: true, Reward: &rewardOne})
	rec1.Record(swebench.Event{Time: ts.Add(2 * time.Second), Event: swebench.EventReap, DurMS: 40, OK: true, Metrics: map[string]float64{"orphan_count": 0}})
	_ = rec1.Close()

	rwPath := filepath.Join(dir, "run_window.json")
	if err := swebench.WriteRunWindow(rwPath, schema.RunWindow{
		RunID:    "cli-run-1",
		TestName: "swebench-cli",
		Tag:      "cand",
		StartTS:  "2026-10-22T01:20:00Z",
		EndTS:    "2026-10-22T01:20:10Z",
	}); err != nil {
		t.Fatalf("WriteRunWindow: %v", err)
	}

	outReportPath := filepath.Join(dir, "report.json")
	mdPath := filepath.Join(dir, "report.md")
	statsPath := filepath.Join(dir, "stats.jsonl")
	globPattern := filepath.Join(dir, "events", "*.jsonl")

	var stdout, stderr bytes.Buffer
	code := runMain([]string{
		"report",
		"-events-glob", globPattern,
		"-run-window", rwPath,
		"-out", outReportPath,
		"-md", mdPath,
		"-stats-out", statsOutPath(statsPath),
		"-validate",
		"-footing", "warm",
		"-min-reward-rate", "0.9",
		"-min-tasks", "2",
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("expected exit 0, got %d (stderr: %s)", code, stderr.String())
	}

	rawStats, err := os.ReadFile(statsPath)
	if err != nil {
		t.Fatalf("read stats.jsonl: %v", err)
	}
	if err := schema.ValidateJSONLAgainstJSONSchema("stats_row.schema.json", bytes.NewReader(rawStats)); err != nil {
		t.Fatalf("stats.jsonl failed schema validation: %v", err)
	}

	// Verify -validate exits non-zero when rule fails (e.g., min-tasks=10).
	stdout.Reset()
	stderr.Reset()
	code = runMain([]string{
		"report",
		"-events-glob", globPattern,
		"-validate",
		"-min-tasks", "10",
	}, &stdout, &stderr)
	if code == 0 {
		t.Fatal("expected non-zero exit code when -validate fails")
	}

	// Verify -compare with -thresholds pass and fail exit codes.
	threshPassPath := filepath.Join(dir, "thresholds-pass.yaml")
	if err := os.WriteFile(threshPassPath, []byte("max_latency_regression_pct: 50.0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	stdout.Reset()
	stderr.Reset()
	code = runMain([]string{
		"report",
		"-in", outReportPath,
		"-compare", outReportPath,
		"-thresholds", threshPassPath,
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("expected compare pass (exit 0), got %d (stderr: %s)", code, stderr.String())
	}

	// Create a baseline report with lower TTFI so candidate exceeds a 5% threshold.
	baseReportPath := filepath.Join(dir, "base-report.json")
	if err := os.WriteFile(baseReportPath, []byte(`{
  "run": "base-run",
  "tasks": 2,
  "rewarded": 2,
  "reward_rate": 1.0,
  "stats": [
    {"event": "ttfi", "count": 2, "p50_ms": 100.0, "p90_ms": 150.0, "p95_ms": 150.0, "max_ms": 150.0}
  ]
}`), 0o644); err != nil {
		t.Fatal(err)
	}
	threshFailPath := filepath.Join(dir, "thresholds-fail.yaml")
	if err := os.WriteFile(threshFailPath, []byte("max_p50_regression_pct:\n  ttfi: 5.0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	stdout.Reset()
	stderr.Reset()
	code = runMain([]string{
		"report",
		"-in", outReportPath,
		"-compare", baseReportPath,
		"-thresholds", threshFailPath,
	}, &stdout, &stderr)
	if code == 0 {
		t.Fatal("expected non-zero exit code when -thresholds detects regression")
	}
}

func TestCLIConvertTraceSubcommandAndFlag(t *testing.T) {
	dir := t.TempDir()
	tracePath := filepath.Join(dir, "trace.jsonl")
	const digest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	traceLines := strings.Join([]string{
		`{"schema_version":"v1","ts":"2026-10-22T12:00:00.005Z","job":"grpo","step":1,"env":"sb-1","instance":"inst-1","image":"reg/img@` + digest + `","op":"create","dur_ms":5,"ok":true}`,
		`{"schema_version":"v1","ts":"2026-10-22T12:00:00.015Z","job":"grpo","step":1,"env":"sb-1","instance":"inst-1","op":"write_file","path":"/workspace/p.diff","bytes":32,"dur_ms":5,"ok":true}`,
		`{"schema_version":"v1","ts":"2026-10-22T12:00:00.045Z","job":"grpo","step":1,"env":"sb-1","instance":"inst-1","op":"exec","command":["pytest","-q"],"dur_ms":10,"exit":0,"ok":true}`,
		`{"schema_version":"v1","ts":"2026-10-22T12:00:00.050Z","job":"grpo","step":1,"env":"sb-1","instance":"inst-1","op":"delete","dur_ms":5,"ok":true}`,
	}, "\n") + "\n"
	if err := os.WriteFile(tracePath, []byte(traceLines), 0o644); err != nil {
		t.Fatal(err)
	}

	outDir1 := filepath.Join(dir, "out-subcmd")
	var stdout, stderr bytes.Buffer
	if code := runMain([]string{"convert-trace", "-in", tracePath, "-out", outDir1, "-scenario", "cli-trace"}, &stdout, &stderr); code != 0 {
		t.Fatalf("convert-trace subcommand failed (exit %d): %s", code, stderr.String())
	}
	sched, err := swebench.ReadSchedule(filepath.Join(outDir1, "schedule.json"))
	if err != nil {
		t.Fatalf("ReadSchedule(outDir1): %v", err)
	}
	if sched.ScenarioName != "cli-trace" || len(sched.Jobs) != 1 || len(sched.Jobs[0].Steps) != 1 {
		t.Fatalf("unexpected converted schedule: %+v", sched)
	}
	traj, err := swebench.LoadTrajectory(filepath.Join(outDir1, "trajectory.yaml"))
	if err != nil {
		t.Fatalf("LoadTrajectory(outDir1): %v", err)
	}
	if len(traj.Steps) != 2 {
		t.Fatalf("expected 2 steps in converted trajectory, got %+v", traj.Steps)
	}

	outDir2 := filepath.Join(dir, "out-flag")
	stdout.Reset()
	stderr.Reset()
	if code := runMain([]string{"run", "-convert-trace", tracePath, "-trace-out", outDir2}, &stdout, &stderr); code != 0 {
		t.Fatalf("run -convert-trace failed (exit %d): %s", code, stderr.String())
	}
	if _, err := swebench.ReadSchedule(filepath.Join(outDir2, "schedule.json")); err != nil {
		t.Fatalf("ReadSchedule(outDir2): %v", err)
	}
}

func statsOutPath(p string) string { return p }

func TestPlanPlacementCmd(t *testing.T) {
	dir := t.TempDir()
	imgA := "registry.example/swebench/a@sha256:" + strings.Repeat("a", 64)
	imgB := "registry.example/swebench/b@sha256:" + strings.Repeat("b", 64)
	manifest := filepath.Join(dir, "tasks.jsonl")
	if err := os.WriteFile(manifest, []byte(
		`{"instance_id":"a","repo":"","image":"`+imgA+`","image_bytes_compressed":3000000000,"patch":"","test_patch":"","eval_script":"","fail_to_pass":[],"pass_to_pass":[],"log_parser":"","eval_type":""}`+"\n"+
			`{"instance_id":"b","repo":"","image":"`+imgB+`","patch":"","test_patch":"","eval_script":"","fail_to_pass":[],"pass_to_pass":[],"log_parser":"","eval_type":""}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	domains := filepath.Join(dir, "domains.json")
	if err := os.WriteFile(domains, []byte(`{"domains":[
		{"name":"d0","selector":{"ate-env/domain":"d0"},"nodes":4,"node_cache_bytes":400000000000},
		{"name":"d1","selector":{"ate-env/domain":"d1"},"nodes":4,"node_cache_bytes":400000000000}]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "plan", "image-placement.json")
	var stderr bytes.Buffer
	if err := planPlacementCmd([]string{"-dataset", manifest, "-domains", domains, "-default-image-size", "1GiB", "-out", out}, &stderr); err != nil {
		t.Fatalf("plan-placement: %v\n%s", err, stderr.String())
	}
	plan, err := swebench.ReadImagePlacement(out)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Images) != 2 || len(plan.Unplaced) != 0 {
		t.Fatalf("plan = %+v", plan)
	}
	if e := plan.Entry(imgA); e == nil || e.SizeAssumed || e.BytesUnpacked != 7500000000 || len(e.Domains) != 1 {
		t.Errorf("a = %+v", e)
	}
	if e := plan.Entry(imgB); e == nil || !e.SizeAssumed || e.BytesCompressed != 1<<30 {
		t.Errorf("b = %+v, want the assumed 1GiB", e)
	}
	if !strings.Contains(stderr.String(), "placed 2 images in 2 domains; 0 unplaced") || !strings.Contains(stderr.String(), "1 images had no size") {
		t.Errorf("summary:\n%s", stderr.String())
	}
	if err := planPlacementCmd([]string{"-dataset", manifest, "-domains", domains, "-hot-demand", "4"}, &stderr); err == nil {
		t.Error("-hot-demand without -schedule accepted")
	}
	// The output of `ate-env placement-domains --json` as the domains file,
	// with -node-cache-bytes for the budget it does not carry.
	apiDomains := filepath.Join(dir, "api-domains.json")
	if err := os.WriteFile(apiDomains, []byte(`{"domains":[
		{"name":"pool-d0","worker_namespace":"ate-system","selector":{"ate-env/domain":"d0"},"nodes":4,"workers":8,"node_slots":1}]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	apiOut := filepath.Join(dir, "api-plan.json")
	if err := planPlacementCmd([]string{"-dataset", manifest, "-domains", apiDomains, "-node-cache-bytes", "8GB", "-default-image-size", "1GiB", "-out", apiOut}, &stderr); err != nil {
		t.Fatalf("plan-placement over the API's domains: %v\n%s", err, stderr.String())
	}
	apiPlan, err := swebench.ReadImagePlacement(apiOut)
	if err != nil {
		t.Fatal(err)
	}
	if d := apiPlan.Domains[0]; d.NodeCacheBytes != 8_000_000_000 || d.NodeSlots != 2 || d.Workers != 8 {
		t.Errorf("domain from the API output = %+v, want the 8GB budget, node_slots 1 per worker x 2 per node, workers kept", d)
	}
	// 7.5 GB unpacked a does not fit the 8 GB budget next to the assumed b (2.5 GB): one is unplaced.
	if len(apiPlan.Unplaced) != 1 {
		t.Errorf("unplaced = %+v, want the budget to bite", apiPlan.Unplaced)
	}
	// A pool no selector addresses is not planned over and the command says
	// why; the plan carries the addressable pool alone.
	skipDomains := filepath.Join(dir, "api-domains-skip.json")
	if err := os.WriteFile(skipDomains, []byte(`{"domains":[
		{"name":"pool-starting","worker_namespace":"ate-system","selector":{"ate-env/domain":"d1"},"nodes":0,"workers":2,"node_slots":10},
		{"name":"pool-d0","worker_namespace":"ate-system","selector":{"ate-env/domain":"d0"},"nodes":4,"workers":8,"node_slots":1}]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	skipOut := filepath.Join(dir, "api-plan-skip.json")
	stderr.Reset()
	if err := planPlacementCmd([]string{"-dataset", manifest, "-domains", skipDomains, "-default-image-size", "1GiB", "-out", skipOut}, &stderr); err != nil {
		t.Fatalf("plan-placement over a file with an unaddressable pool: %v\n%s", err, stderr.String())
	}
	if want := "skipped pool ate-system/pool-starting: its workers report no node"; !strings.Contains(stderr.String(), want) {
		t.Errorf("stderr lacks %q:\n%s", want, stderr.String())
	}
	skipPlan, err := swebench.ReadImagePlacement(skipOut)
	if err != nil {
		t.Fatal(err)
	}
	if len(skipPlan.Domains) != 1 || skipPlan.Domains[0].Name != "pool-d0" {
		t.Errorf("plan domains = %+v, want pool-d0 alone", skipPlan.Domains)
	}
	if err := planPlacementCmd([]string{"-dataset", manifest, "-domains", apiDomains, "-node-cache-bytes", "lots"}, &stderr); err == nil {
		t.Error("-node-cache-bytes lots accepted")
	}
	// A budget of zero is not "no budget": it is refused, before the dataset
	// is read.
	for _, v := range []string{"0", "0GB", "0.4B"} {
		if err := planPlacementCmd([]string{"-dataset", filepath.Join(dir, "missing.jsonl"), "-domains", apiDomains, "-node-cache-bytes", v}, &stderr); err == nil || !strings.Contains(err.Error(), "not a budget above zero") {
			t.Errorf("-node-cache-bytes %s: err = %v, want a refusal before the dataset is read", v, err)
		}
	}
	// -help names each flag's argument by its type: a backquoted span in a
	// usage string would become the argument's name (flag.UnquoteUsage).
	var help bytes.Buffer
	if err := planPlacementCmd([]string{"-h"}, &help); !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("-h: err = %v, want flag.ErrHelp", err)
	}
	flagLine := regexp.MustCompile(`^  -[a-z-]+( (string|int|float|duration|uint|value))?$`)
	var flagLines int
	for _, line := range strings.Split(help.String(), "\n") {
		if !strings.HasPrefix(line, "  -") {
			continue
		}
		flagLines++
		if !flagLine.MatchString(line) {
			t.Errorf("-h prints %q, want the flag and its type", line)
		}
	}
	if flagLines == 0 || !strings.Contains(help.String(), "  -domains string\n") || !strings.Contains(help.String(), "  -node-cache-bytes string\n") {
		t.Errorf("-h output lacks -domains string and -node-cache-bytes string:\n%s", help.String())
	}
	sched := filepath.Join(dir, "schedule.json")
	all, err := swebench.LoadDataset(manifest)
	if err != nil {
		t.Fatal(err)
	}
	resolved, err := swebench.ResolveSingleJobSchedule("sched", 1, schema.ParkSuspendAsync, 1, 0, 1, all)
	if err != nil {
		t.Fatal(err)
	}
	if err := swebench.WriteSchedule(sched, resolved); err != nil {
		t.Fatal(err)
	}
	// A schedule names the images; the selection flags do not apply with it,
	// and the whole manifest supplies the sizes.
	if err := planPlacementCmd([]string{"-dataset", manifest, "-domains", domains, "-schedule", sched, "-images", "1", "-out", filepath.Join(dir, "p3.json")}, &stderr); err == nil {
		t.Error("-schedule with -images accepted")
	}
	if err := planPlacementCmd([]string{"-dataset", manifest, "-domains", domains, "-schedule", sched, "-default-image-size", "0", "-out", filepath.Join(dir, "p3.json")}, &stderr); err != nil {
		t.Fatalf("plan with schedule: %v\n%s", err, stderr.String())
	}
	withSched, err := swebench.ReadImagePlacement(filepath.Join(dir, "p3.json"))
	if err != nil {
		t.Fatal(err)
	}
	if e := withSched.Entry(imgA); e == nil || e.SizeAssumed || e.Demand != 1 {
		t.Errorf("a with schedule = %+v, want its manifest size and demand 1", e)
	}
	if err := planPlacementCmd([]string{"-dataset", manifest, "-domains", domains, "stray"}, &stderr); err == nil {
		t.Error("a positional argument was accepted")
	}
	if err := planPlacementCmd([]string{"-dataset", manifest}, &stderr); err == nil {
		t.Error("missing -domains accepted")
	}
	if runMain([]string{"plan-placement", "-dataset", manifest, "-domains", domains, "-out", filepath.Join(dir, "p2.json")}, &stderr, &stderr) != 0 {
		t.Errorf("runMain plan-placement failed:\n%s", stderr.String())
	}
}

// fakeWarmer is an in-memory swebench.ImageWarmer: goldens are ready at
// once, probes land round-robin on the two nodes of their domain.
type fakeWarmer struct {
	mu      sync.Mutex
	counter map[string]int
	nodes   map[string]string
	deleted []string
	// short leaves one node of every domain uncovered.
	short bool
	// onDelete, when set, runs after the n-th probe delete with the context
	// of the pass.
	onDelete func(n int, pass context.Context)
	pass     context.Context
	// failDeletes is how many probe deletes fail (the first ones); those
	// probes stay undeleted.
	failDeletes int
	// pending leaves every golden baking for the whole pass.
	pending bool
	// readyOnPoll settles a pending golden on the first ImageStatus poll.
	readyOnPoll bool
	// settleAfterPolls, when > 0, settles a pending golden once ImageStatus has
	// been called that many times.
	settleAfterPolls int
	polls            int
	// onWarm, when set, runs inside WarmImage while inFlight counts concurrent
	// calls, so tests can observe -image-concurrency.
	onWarm      func(inFlight int)
	inFlight    int
	maxInFlight int
	// calls keeps the options of each WarmImage call.
	calls []swebench.WarmOptions
}

// spanSink is an in-process OTLP trace collector: the spans the exporter
// SetupOTel installs sends, by name, with whether each had a parent.
type spanSink struct {
	coltracepb.UnimplementedTraceServiceServer
	mu      sync.Mutex
	names   []string
	parents map[string]bool
}

func (s *spanSink) Export(_ context.Context, req *coltracepb.ExportTraceServiceRequest) (*coltracepb.ExportTraceServiceResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, rs := range req.GetResourceSpans() {
		for _, ss := range rs.GetScopeSpans() {
			for _, sp := range ss.GetSpans() {
				s.names = append(s.names, sp.GetName())
				s.parents[fmt.Sprintf("%x", sp.GetSpanId())] = len(sp.GetParentSpanId()) > 0
				if len(sp.GetParentSpanId()) == 0 {
					s.names = append(s.names, "orphan:"+sp.GetName())
				}
			}
		}
	}
	return &coltracepb.ExportTraceServiceResponse{}, nil
}

func (s *spanSink) count(name string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, x := range s.names {
		if x == name {
			n++
		}
	}
	return n
}

func (s *spanSink) orphans(name string) int { return s.count("orphan:" + name) }

func (s *spanSink) all() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.names...)
}

func (f *fakeWarmer) EnsureImageTemplate(ctx context.Context, _ string) (swebench.ImageState, error) {
	f.mu.Lock()
	f.pass = ctx
	pending := f.pending
	f.mu.Unlock()
	if pending {
		return swebench.ImageState{Template: "default-template-x", Exists: true, Golden: swebench.GoldenPending}, nil
	}
	return swebench.ImageState{Template: "default-template-x", Exists: true, Golden: swebench.GoldenReady, Tag: "golden-x"}, nil
}

func (f *fakeWarmer) ImageStatus(ctx context.Context, image string) (swebench.ImageState, error) {
	f.mu.Lock()
	f.polls++
	if f.readyOnPoll || (f.settleAfterPolls > 0 && f.polls >= f.settleAfterPolls) {
		f.pending = false
	}
	f.mu.Unlock()
	return f.EnsureImageTemplate(ctx, image)
}

// WarmImage covers the domain's two nodes in one round, as ate-env-api's
// does, and reports the probes it "deleted".
func (f *fakeWarmer) WarmImage(_ context.Context, image string, opts swebench.WarmOptions, onProbe func(swebench.WarmProbe)) (swebench.WarmCoverage, error) {
	domain := opts.WorkerSelector["ate-env/domain"]
	countKey := domain + "/" + image
	f.mu.Lock()
	f.calls = append(f.calls, opts)
	f.inFlight++
	cur := f.inFlight
	if cur > f.maxInFlight {
		f.maxInFlight = cur
	}
	hookWarm := f.onWarm
	f.mu.Unlock()
	if hookWarm != nil {
		hookWarm(cur)
	}
	defer func() {
		f.mu.Lock()
		f.inFlight--
		f.mu.Unlock()
	}()
	cov := swebench.WarmCoverage{Wanted: opts.Nodes, Rounds: 1}
	seen := map[string]bool{}
	for k := 0; k < opts.Nodes*opts.ProbesPerNode; k++ {
		id := fmt.Sprintf("%s-1-%d", opts.RunID, k)
		f.mu.Lock()
		node := fmt.Sprintf("node-%s-%d", domain, f.counter[countKey]%2)
		if f.short {
			node = fmt.Sprintf("node-%s-0", domain)
		}
		f.counter[countKey]++
		f.nodes[id] = node
		f.mu.Unlock()
		seen[node] = true
		cov.Probes++
		if onProbe != nil {
			onProbe(swebench.WarmProbe{ID: id, Node: node, Round: 1, Duration: time.Millisecond})
		}
		f.mu.Lock()
		if f.failDeletes > 0 {
			f.failDeletes--
			f.mu.Unlock()
			cov.UndeletedProbes = append(cov.UndeletedProbes, id)
			continue
		}
		f.deleted = append(f.deleted, id)
		n, hook, pass := len(f.deleted), f.onDelete, f.pass
		f.mu.Unlock()
		if hook != nil {
			hook(n, pass)
		}
	}
	for n := range seen {
		cov.Nodes = append(cov.Nodes, n)
	}
	sort.Strings(cov.Nodes)
	cov.Complete = len(cov.Nodes) >= opts.Nodes
	return cov, nil
}

func TestPreflightCmd(t *testing.T) {
	dir := t.TempDir()
	imgA := "registry.example/swebench/a@sha256:" + strings.Repeat("a", 64)
	plan := filepath.Join(dir, "image-placement.json")
	if err := os.WriteFile(plan, []byte(`{"schema_version":"v1","unpack_factor":1,"replication":1,
		"domains":[{"name":"d0","selector":{"ate-env/domain":"d0"},"nodes":2,"node_cache_bytes":0,"assigned_bytes":1,"image_count":1}],
		"images":[{"image":"`+imgA+`","domains":["d0"],"bytes_compressed":1,"bytes_unpacked":1}]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	warmer := &fakeWarmer{counter: map[string]int{}, nodes: map[string]string{}}
	testPreflightBackend = warmer
	t.Cleanup(func() { testPreflightBackend = nil })
	events := filepath.Join(dir, "run")
	var stderr bytes.Buffer
	if err := preflightCmd([]string{"-plan", plan, "-events-dir", events, "-run-id", "pf-t", "-probes-per-node", "1", "-golden-poll", "1ms"}, &stderr); err != nil {
		t.Fatalf("preflight: %v\n%s", err, stderr.String())
	}
	report, err := os.ReadFile(filepath.Join(events, "preflight-coverage.json"))
	if err != nil {
		t.Fatal(err)
	}
	var cov schema.PreflightCoverage
	if err := json.Unmarshal(report, &cov); err != nil {
		t.Fatal(err)
	}
	if err := cov.Validate(); err != nil {
		t.Fatal(err)
	}
	if !cov.Complete || cov.RunID != "pf-t" || len(cov.Domains) != 1 || len(cov.Domains[0].NodesSeen) != 2 {
		t.Errorf("coverage = %+v", cov)
	}
	if len(warmer.deleted) != 2 {
		t.Errorf("deleted = %v, want the two probes", warmer.deleted)
	}
	if _, err := os.Stat(filepath.Join(events, "preflight-events.jsonl")); err != nil {
		t.Errorf("events file: %v", err)
	}
	if !strings.Contains(stderr.String(), "pre-flight complete: goldens 1/1 ready") {
		t.Errorf("summary:\n%s", stderr.String())
	}
	if err := preflightCmd([]string{"-events-dir", events}, &stderr); err == nil {
		t.Error("missing -plan accepted")
	}
	if err := preflightCmd([]string{"-plan", plan, "-events-dir", events, "stray"}, &stderr); err == nil || !strings.Contains(err.Error(), "positional") {
		t.Errorf("a positional argument: err = %v, want a refusal", err)
	}
	if err := preflightCmd([]string{"-plan", plan, "-events-dir", events, "-out", filepath.Join(dir, "x.jsonl")}, &stderr); err == nil || !strings.Contains(err.Error(), "exclude") {
		t.Errorf("-events-dir with -out: err = %v, want a refusal", err)
	}
	if err := preflightCmd([]string{"-plan", plan}, &stderr); err == nil {
		t.Error("missing -events-dir and -out accepted")
	}
	outEvents := filepath.Join(dir, "nested", "pf.jsonl")
	// No -run-id: the default pf-<6 random characters> reaches the coverage.
	if runMain([]string{"preflight", "-plan", plan, "-out", outEvents, "-coverage-out", filepath.Join(dir, "cov.json"), "-probes-per-node", "1"}, &stderr, &stderr) != 0 {
		t.Fatalf("runMain preflight failed:\n%s", stderr.String())
	}
	if cov2, err := swebench.ReadPreflightCoverage(filepath.Join(dir, "cov.json")); err != nil || !regexp.MustCompile(`^pf-[a-z0-9]{6}$`).MatchString(cov2.RunID) {
		t.Errorf("default run id: coverage=%+v err=%v, want pf-<6 characters>", cov2, err)
	}
	rawEvents, err := os.ReadFile(outEvents)
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(strings.TrimSpace(string(rawEvents)), "\n") {
		if err := schema.ValidateAgainstJSONSchema("event.schema.json", []byte(line)); err != nil {
			t.Errorf("preflight event %s: %v", line, err)
		}
	}
	var badCovStderr bytes.Buffer
	badCovPath := filepath.Join(outEvents, "unwritable-cov.json")
	if err := preflightCmd([]string{"-plan", plan, "-out", filepath.Join(dir, "pf2.jsonl"), "-coverage-out", badCovPath, "-probes-per-node", "1", "-golden-poll", "1ms"}, &badCovStderr); err == nil {
		t.Error("unwritable -coverage-out accepted")
	}
	if strings.Contains(badCovStderr.String(), "wrote "+badCovPath) {
		t.Errorf("stderr falsely reported wrote %s:\n%s", badCovPath, badCovStderr.String())
	}
	// -events-dir that names a run's events/ directory: the files go next to
	// it, so events/*.jsonl stays the run's shards only.
	bundle := filepath.Join(dir, "bundle")
	if err := preflightCmd([]string{"-plan", plan, "-events-dir", filepath.Join(bundle, "events"), "-probes-per-node", "1", "-golden-poll", "1ms"}, &stderr); err != nil {
		t.Fatalf("preflight -events-dir .../events: %v", err)
	}
	if inEvents, _ := filepath.Glob(filepath.Join(bundle, "events", "*")); len(inEvents) != 0 {
		t.Errorf("the pre-flight wrote into events/: %v", inEvents)
	}
	for _, name := range []string{"preflight-events.jsonl", "preflight-coverage.json"} {
		if _, err := os.Stat(filepath.Join(bundle, name)); err != nil {
			t.Errorf("%s next to events/: %v", name, err)
		}
	}
	// One path for the events and the coverage is refused before any file.
	same := filepath.Join(dir, "same.json")
	if err := preflightCmd([]string{"-plan", plan, "-out", same, "-coverage-out", filepath.Join(dir, ".", "same.json"), "-probes-per-node", "1", "-golden-poll", "1ms"}, &stderr); err == nil || !strings.Contains(err.Error(), "same file") {
		t.Errorf("-out and -coverage-out on one path: err = %v, want a refusal", err)
	}
	if _, err := os.Stat(same); err == nil {
		t.Errorf("the refused command created %s", same)
	}
}

// writeParkEachRun writes a complete -park-each steps run: two steps on one
// environment, parked inside the barrier (suspend events, no park event),
// with the loader's labels on the run event.
func writeParkEachRun(t *testing.T, dir, name, runID, park string) string {
	t.Helper()
	labels := map[string]string{"mode": "steps", "width": "1", "images": "1", "trajectory": "t",
		"rollouts": "1", "steps": "2", "park": park, "park_each": "true"}
	var buf bytes.Buffer
	for _, e := range []swebench.Event{
		{RunID: runID, Event: swebench.EventCreate, Env: "e1", Step: 1, DurMS: 100, OK: true},
		{RunID: runID, Event: swebench.EventTask, Env: "e1", Step: 1, DurMS: 50, OK: true},
		{RunID: runID, Event: swebench.EventSuspend, Env: "e1", Step: 1, DurMS: 20, OK: true},
		{RunID: runID, Event: swebench.EventBarrier, Step: 1, DurMS: 200, OK: true, Count: 1},
		{RunID: runID, Event: swebench.EventWake, Env: "e1", Step: 2, DurMS: 30, OK: true},
		{RunID: runID, Event: swebench.EventTask, Env: "e1", Step: 2, DurMS: 50, OK: true},
		{RunID: runID, Event: swebench.EventSuspend, Env: "e1", Step: 2, DurMS: 20, OK: true},
		{RunID: runID, Event: swebench.EventBarrier, Step: 2, DurMS: 120, OK: true, Count: 1},
		{RunID: runID, Event: swebench.EventDelete, Env: "e1", Step: 2, DurMS: 10, OK: true},
		{RunID: runID, Event: swebench.EventRun, Name: "steps", DurMS: 1000, OK: true, Count: 2, Labels: labels},
	} {
		b, err := json.Marshal(e)
		if err != nil {
			t.Fatal(err)
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

// A -park-each run records no park event; report and report -arm take the
// park mode from the run's park label, not from the suspend events.
func TestReportParkModeFromLabel(t *testing.T) {
	dir := t.TempDir()
	a := writeParkEachRun(t, dir, "a.jsonl", "r1", "suspend-async")
	b := writeParkEachRun(t, dir, "b.jsonl", "r2", "suspend-async")

	single := filepath.Join(dir, "report.json")
	if err := reportCmd([]string{a, "-json", single}, io.Discard); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(single)
	if err != nil {
		t.Fatal(err)
	}
	var rep swebench.Report
	if err := json.Unmarshal(raw, &rep); err != nil {
		t.Fatal(err)
	}
	if rep.ParkMode != "suspend-async" || rep.LifecyclePolicy == nil || rep.LifecyclePolicy.ParkMode != "suspend-async" {
		t.Fatalf("report.json park_mode %q lifecycle %+v, want suspend-async", rep.ParkMode, rep.LifecyclePolicy)
	}

	arms := filepath.Join(dir, "arms.json")
	var text bytes.Buffer
	if err := reportCmd([]string{"-arm", "local=" + a + "," + b, "-json", arms}, &text); err != nil {
		t.Fatal(err)
	}
	flat := strings.Join(strings.Fields(text.String()), " ")
	for _, want := range []string{"reps 2", "park suspend-async", "park_each true"} {
		if !strings.Contains(flat, want) {
			t.Errorf("-arm output lacks %q:\n%s", want, text.String())
		}
	}
	raw, err = os.ReadFile(arms)
	if err != nil {
		t.Fatal(err)
	}
	var reps []swebench.Report
	if err := json.Unmarshal(raw, &reps); err != nil {
		t.Fatal(err)
	}
	if len(reps) != 1 || reps[0].ParkMode != "suspend-async" || reps[0].LifecyclePolicy == nil || reps[0].LifecyclePolicy.ParkMode != "suspend-async" {
		t.Fatalf("-arm -json: %+v", reps)
	}
}

// -placement is read and checked before -dry-run returns and whatever backend
// runs: the plan must know every selected image, and only the ate-env API
// driver places environments.
func TestRunCmdPlacementFlag(t *testing.T) {
	const digest = "sha256:" + "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	dir := t.TempDir()
	manifest := filepath.Join(dir, "cmd.jsonl")
	if err := os.WriteFile(manifest, []byte(
		`{"kind":"command","instance_id":"a","image":"reg/a@`+digest+`","command":"true"}`+"\n"+
			`{"kind":"command","instance_id":"b","image":"reg/b@`+digest+`","command":"true"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	plan := func(name, body string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}
	domains := `"domains":[{"name":"d0","selector":{"ate-env/domain":"d0"},"nodes":1,"node_cache_bytes":0,"assigned_bytes":0,"image_count":1}]`
	partial := plan("partial.json", `{"schema_version":"v1","unpack_factor":1,"replication":1,`+domains+`,"images":[{"image":"reg/a@`+digest+`","domains":["d0"],"bytes_compressed":1,"bytes_unpacked":1}]}`)
	full := plan("full.json", `{"schema_version":"v1","unpack_factor":1,"replication":1,`+domains+`,"images":[{"image":"reg/a@`+digest+`","domains":["d0"],"bytes_compressed":1,"bytes_unpacked":1}],"unplaced":[{"image":"reg/b@`+digest+`","reason":"over budget"}]}`)

	err := runCmd([]string{"-dataset", manifest, "-dry-run", "-placement", partial})
	if err == nil || !strings.Contains(err.Error(), "neither places nor lists as unplaced 1 of the 2") {
		t.Errorf("-dry-run with a plan missing an image: err = %v, want the missing image named", err)
	}
	if err := runCmd([]string{"-dataset", manifest, "-dry-run", "-placement", full}); err != nil {
		t.Errorf("-dry-run with a complete plan: %v", err)
	}
	err = runCmd([]string{"-dataset", manifest, "-dry-run", "-placement", full, "-backend", "agent-sandbox", "-access", "sdk"})
	if err == nil || !strings.Contains(err.Error(), "cannot place") {
		t.Errorf("-placement on agent-sandbox: err = %v, want a refusal", err)
	}
	err = runCmd([]string{"-dataset", manifest, "-dry-run", "-placement", full, "-access", "sdk"})
	if err == nil || !strings.Contains(err.Error(), "cannot place") {
		t.Errorf("-placement on substrate/sdk: err = %v, want a refusal", err)
	}
	err = runCmd([]string{"-dataset", manifest, "-dry-run", "-placement", filepath.Join(dir, "none.json")})
	if err == nil {
		t.Error("a missing plan file was accepted")
	}
	err = runCmd([]string{"-dataset", manifest, "-dry-run", "-domain-width", "2"})
	if err == nil || !strings.Contains(err.Error(), "-domain-width needs") {
		t.Errorf("-domain-width without -placement: err = %v, want a refusal", err)
	}
	for _, n := range []string{"2", "-1"} {
		err = runCmd([]string{"-dataset", manifest, "-dry-run", "-mode", "steps", "-placement", full, "-domain-width", n})
		if err == nil || !strings.Contains(err.Error(), "domain width applies to eval mode") {
			t.Errorf("-domain-width %s in steps mode: err = %v, want a refusal", n, err)
		}
	}
	if err := runCmd([]string{"-dataset", manifest, "-dry-run", "-placement", full, "-domain-width", "2"}); err != nil {
		t.Errorf("-dry-run with -placement and -domain-width: %v", err)
	}

	// With the test backend the run goes through and the run event carries
	// the plan's name.
	testBackendOverride = e2eFakeBackend{}
	t.Cleanup(func() { testBackendOverride = nil })
	events := filepath.Join(dir, "events.jsonl")
	if err := runCmd([]string{"-dataset", manifest, "-placement", full, "-run-id", "pl", "-out", events, "-width", "2"}); err != nil {
		t.Fatalf("run with -placement: %v", err)
	}
	raw, err := os.ReadFile(events)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"placement":"full.json"`) {
		t.Errorf("run event lacks the placement label:\n%s", raw)
	}
}

// -task-order reaches the run: a round run's run event carries the label, and
// round with -strategy is refused before the run starts.
func TestRunCmdTaskOrderFlag(t *testing.T) {
	const digest = "sha256:" + "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	dir := t.TempDir()
	manifest := filepath.Join(dir, "cmd.jsonl")
	if err := os.WriteFile(manifest, []byte(`{"kind":"command","instance_id":"a","image":"reg/a@`+digest+`","command":"true"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	err := runCmd([]string{"-dataset", manifest, "-dry-run", "-task-order", "round", "-strategy", "naive"})
	if err == nil || !strings.Contains(err.Error(), "task order round belongs to eval's loop; it cannot be combined with a strategy") {
		t.Errorf("-task-order round with -strategy: err = %v, want a refusal", err)
	}

	testBackendOverride = e2eFakeBackend{}
	t.Cleanup(func() { testBackendOverride = nil })
	events := filepath.Join(dir, "events.jsonl")
	if err := runCmd([]string{"-dataset", manifest, "-task-order", "round", "-tasks-per-image", "2", "-run-id", "to", "-out", events, "-width", "1"}); err != nil {
		t.Fatalf("run with -task-order round: %v", err)
	}
	raw, err := os.ReadFile(events)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"task_order":"round"`) {
		t.Errorf("run event lacks the task_order label:\n%s", raw)
	}
}

func TestReportCmdPreflightCoverageTakesOneEventsFile(t *testing.T) {
	err := reportCmd([]string{"-arm", "a=nofile.jsonl", "-preflight-coverage", "cov.json"}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "-preflight-coverage") {
		t.Errorf("-arm with -preflight-coverage: err = %v, want a refusal naming the flag", err)
	}
}

// e2ePreflightBackend is a Backend that is also an ImageWarmer, for run
// -preflight: the fake warmer's probes, the end-to-end fake's environments.
type e2ePreflightBackend struct {
	e2eFakeBackend
	*fakeWarmer
}

func TestRunCmdPreflight(t *testing.T) {
	dir := t.TempDir()
	imgA := "registry.example/swebench/a@sha256:" + strings.Repeat("a", 64)
	manifest := filepath.Join(dir, "tasks.jsonl")
	if err := os.WriteFile(manifest, []byte(`{"instance_id":"a","repo":"r","image":"`+imgA+`","patch":"diff","eval_script":"#!/bin/sh\nexit 0","log_parser":"parse_log_pytest"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	plan := filepath.Join(dir, "image-placement.json")
	if err := os.WriteFile(plan, []byte(`{"schema_version":"v1","unpack_factor":1,"replication":1,
		"domains":[{"name":"d0","selector":{"ate-env/domain":"d0"},"nodes":2,"node_cache_bytes":0,"assigned_bytes":1,"image_count":1}],
		"images":[{"image":"`+imgA+`","domains":["d0"],"bytes_compressed":1,"bytes_unpacked":1}]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	warmer := &fakeWarmer{counter: map[string]int{}, nodes: map[string]string{}}
	testBackendOverride = e2ePreflightBackend{fakeWarmer: warmer}
	t.Cleanup(func() { testBackendOverride = nil })

	if err := runCmd([]string{"-dataset", manifest, "-mode", "eval", "-width", "1", "-run-id", "pf-run", "-out", filepath.Join(dir, "x.jsonl"), "-preflight"}); err == nil || !strings.Contains(err.Error(), "needs -placement") {
		t.Fatalf("-preflight without -placement: err = %v, want a refusal", err)
	}
	events := filepath.Join(dir, "run")
	if err := runCmd([]string{"-dataset", manifest, "-mode", "eval", "-width", "1", "-run-id", "pf-run", "-events-dir", events, "-placement", plan, "-preflight"}); err != nil {
		t.Fatalf("run -preflight: %v", err)
	}
	// The pre-flight's files sit next to the run's events directory, not in
	// it, and the coverage is complete over the run's image.
	cov, err := swebench.ReadPreflightCoverage(filepath.Join(events, "preflight-coverage.json"))
	if err != nil {
		t.Fatal(err)
	}
	// The probes are named after the run and the worker, within WarmImage's
	// 20 characters, so two loaders on one cluster never name a probe alike.
	if !cov.Complete || len(cov.Domains) != 1 || len(cov.Domains[0].NodesSeen) != 2 || cov.RunID != preflightRunID("pf-run", "") || !regexp.MustCompile(`^pf-[0-9a-f]{6}$`).MatchString(cov.RunID) {
		t.Errorf("coverage = %+v, want run id %s", cov, preflightRunID("pf-run", ""))
	}
	if preflightRunID("pf-run", "w1") == preflightRunID("pf-run", "w2") || preflightRunID("a", "") == preflightRunID("b", "") {
		t.Error("the pre-flight run id must differ per run id and per worker")
	}
	if _, err := os.Stat(filepath.Join(events, "preflight-events.jsonl")); err != nil {
		t.Errorf("preflight events: %v", err)
	}
	// The pre-flight's defaults: 2 probes per node on the plan's 2 nodes.
	if len(warmer.deleted) != 4 {
		t.Errorf("probes deleted = %v, want the round's four", warmer.deleted)
	}
	shards, _ := filepath.Glob(filepath.Join(events, "events", "*.jsonl"))
	if len(shards) != 1 {
		t.Fatalf("event shards = %v, want the run's one; the probes must not be in it", shards)
	}
	raw, err := os.ReadFile(shards[0])
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "preflight_probe") {
		t.Errorf("the run's shard carries pre-flight events:\n%s", raw)
	}
	// The report reads the coverage as Rule 1 evidence.
	summary := filepath.Join(dir, "summary.json")
	if err := reportCmd([]string{shards[0], "-validate", "-footing", "warm", "-preflight-coverage", filepath.Join(events, "preflight-coverage.json"), "-json", summary}); err != nil {
		t.Fatalf("report: %v", err)
	}
	rep, err := os.ReadFile(summary)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(rep), "pre-flight coverage complete") {
		t.Errorf("report validity evidence missing:\n%s", rep)
	}

	// With tracing on, the pre-flight's events become spans under the run
	// span, as the run's own events do: the OTLP exporter SetupOTel installs
	// sends them to an in-process collector.
	sink := &spanSink{parents: map[string]bool{}}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	collector := grpc.NewServer()
	coltracepb.RegisterTraceServiceServer(collector, sink)
	go func() { _ = collector.Serve(lis) }()
	t.Cleanup(collector.Stop)
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://"+lis.Addr().String())
	events2 := filepath.Join(dir, "run-traced")
	if err := runCmd([]string{"-dataset", manifest, "-mode", "eval", "-width", "1", "-run-id", "pf-run-t", "-events-dir", events2, "-placement", plan, "-preflight", "-enable-tracing"}); err != nil {
		t.Fatalf("run -preflight -enable-tracing: %v", err)
	}
	probes, runSpans := sink.count("preflight_probe"), sink.count(tracingServiceName+".run")
	if probes != 4 || runSpans != 1 {
		t.Errorf("spans at the collector: %d preflight_probe (want 4), %d run (want 1); all: %v", probes, runSpans, sink.all())
	}
	if orphans := sink.orphans("preflight_probe"); orphans != 0 {
		t.Errorf("%d preflight_probe spans without a parent; want the run span above each", orphans)
	}

	// An incomplete pre-flight is logged and the run goes on; a coverage
	// that cannot be written fails the command, so no stale file is trusted.
	warmer.short = true
	events3 := filepath.Join(dir, "run-short")
	if err := runCmd([]string{"-dataset", manifest, "-mode", "eval", "-width", "1", "-run-id", "pf-run-s", "-events-dir", events3, "-placement", plan, "-preflight"}); err != nil {
		t.Fatalf("run with an incomplete pre-flight: %v, want the run to go on", err)
	}
	if cov, err := swebench.ReadPreflightCoverage(filepath.Join(events3, "preflight-coverage.json")); err != nil || cov.Complete {
		t.Errorf("short coverage: %+v err=%v, want written and incomplete", cov, err)
	}
	warmer.short = false
	events4 := filepath.Join(dir, "run-unwritable")
	if err := os.MkdirAll(filepath.Join(events4, "preflight-coverage.json"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := runCmd([]string{"-dataset", manifest, "-mode", "eval", "-width", "1", "-run-id", "pf-run-u", "-events-dir", events4, "-placement", plan, "-preflight"}); err == nil || !strings.Contains(err.Error(), "writing coverage") {
		t.Fatalf("coverage not writable: err = %v, want the command to fail", err)
	}

	// A plan that places none of the run's images fails before any file,
	// also under -dry-run.
	emptyPlan := filepath.Join(dir, "empty-plan.json")
	if err := os.WriteFile(emptyPlan, []byte(`{"schema_version":"v1","unpack_factor":1,"replication":1,
		"domains":[{"name":"d0","selector":{"ate-env/domain":"d0"},"nodes":2,"node_cache_bytes":0,"assigned_bytes":0,"image_count":0}],
		"images":[],"unplaced":[{"image":"`+imgA+`","reason":"no domain has room"}]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := runCmd([]string{"-dataset", manifest, "-mode", "eval", "-width", "1", "-run-id", "pf-run-e", "-events-dir", filepath.Join(dir, "run-empty"), "-placement", emptyPlan, "-preflight", "-dry-run"}); err == nil || !strings.Contains(err.Error(), "no image of the pass is placed") {
		t.Fatalf("-preflight -dry-run over an empty plan: err = %v, want the pass's refusal", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "run-empty", "preflight-events.jsonl")); err == nil {
		t.Error("an events file was created for a refused pass")
	}

	// -events-dir that names the events/ directory itself: the shard goes
	// into it (NewShardRecorder), the pre-flight's files next to it, so
	// events/*.jsonl stays the run's shards only.
	bundle := filepath.Join(dir, "bundle")
	if err := runCmd([]string{"-dataset", manifest, "-mode", "eval", "-width", "1", "-trajectory", "workload-file-read-one", "-run-id", "pf-run-b", "-events-dir", filepath.Join(bundle, "events") + "/", "-placement", plan, "-preflight"}); err != nil {
		t.Fatalf("run -preflight -events-dir .../events: %v", err)
	}
	if inEvents, _ := filepath.Glob(filepath.Join(bundle, "events", "*")); len(inEvents) != 1 || filepath.Base(inEvents[0]) != "worker-0.jsonl" {
		t.Errorf("%s holds %v, want the run's shard only", filepath.Join(bundle, "events"), inEvents)
	}
	for _, name := range []string{"preflight-events.jsonl", "preflight-coverage.json"} {
		if _, err := os.Stat(filepath.Join(bundle, name)); err != nil {
			t.Errorf("%s next to events/: %v", name, err)
		}
	}
	// The same for -out inside an events/ directory.
	bundle2 := filepath.Join(dir, "bundle-out")
	if err := os.MkdirAll(filepath.Join(bundle2, "events"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := runCmd([]string{"-dataset", manifest, "-mode", "eval", "-width", "1", "-trajectory", "workload-file-read-one", "-run-id", "pf-run-o", "-out", filepath.Join(bundle2, "events", "w0.jsonl"), "-placement", plan, "-preflight"}); err != nil {
		t.Fatalf("run -preflight -out .../events/w0.jsonl: %v", err)
	}
	if inEvents, _ := filepath.Glob(filepath.Join(bundle2, "events", "*")); len(inEvents) != 1 {
		t.Errorf("%s holds %v, want w0.jsonl only", filepath.Join(bundle2, "events"), inEvents)
	}
	if _, err := os.Stat(filepath.Join(bundle2, "preflight-coverage.json")); err != nil {
		t.Errorf("coverage next to events/: %v", err)
	}
	// -out that is one of the pre-flight's own files is refused before any
	// file is written: the run and the pass would write the same file.
	for _, name := range []string{"preflight-events.jsonl", "preflight-coverage.json"} {
		clash := filepath.Join(dir, name)
		err := runCmd([]string{"-dataset", manifest, "-mode", "eval", "-width", "1", "-trajectory", "workload-file-read-one", "-run-id", "pf-run-c", "-out", clash, "-placement", plan, "-preflight"})
		if err == nil || !strings.Contains(err.Error(), "the pre-flight writes") {
			t.Errorf("-out %s with -preflight: err = %v, want a refusal", name, err)
		}
		if _, serr := os.Stat(clash); serr == nil {
			t.Errorf("the refused command created %s", clash)
		}
	}

	// A cancel that lands during the pass (here: SIGINT once the last probe
	// is deleted) fails the command and no task runs.
	warmer.deleted = nil
	warmer.onDelete = func(n int, pass context.Context) {
		if n == 4 {
			if err := syscall.Kill(os.Getpid(), syscall.SIGINT); err != nil {
				t.Error(err)
			}
			<-pass.Done()
		}
	}
	events5 := filepath.Join(dir, "run-cancelled")
	err = runCmd([]string{"-dataset", manifest, "-mode", "eval", "-width", "1", "-trajectory", "workload-file-read-one", "-run-id", "pf-run-x", "-events-dir", events5, "-placement", plan, "-preflight"})
	warmer.onDelete = nil
	if err == nil || !strings.Contains(err.Error(), "-preflight:") || !errors.Is(err, context.Canceled) {
		t.Fatalf("run -preflight cancelled after the last probe: err = %v, want -preflight: context canceled", err)
	}
	if raw, _ := os.ReadFile(filepath.Join(events5, "events", "worker-0.jsonl")); len(raw) != 0 {
		t.Errorf("a cancelled pre-flight ran tasks:\n%s", raw)
	}

	// A refused -preflight (the backend is not the ate-env API) does not
	// truncate an existing events file.
	testBackendOverride = e2eFakeBackend{}
	keep := filepath.Join(dir, "keep.jsonl")
	if err := os.WriteFile(keep, []byte("{\"event\":\"run\"}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := runCmd([]string{"-dataset", manifest, "-mode", "eval", "-width", "1", "-run-id", "pf-run", "-out", keep, "-placement", plan, "-preflight"}); err == nil || !strings.Contains(err.Error(), "needs the ate-env API backend") {
		t.Fatalf("-preflight on a backend without WarmImage: err = %v, want a refusal", err)
	}
	if raw, _ := os.ReadFile(keep); !strings.Contains(string(raw), `"event":"run"`) {
		t.Errorf("the refusal truncated %s: %q", keep, raw)
	}
}

// A pass that covers every node but cannot delete a probe returns an error
// with a complete coverage. The run goes on, and its log says that: coverage
// complete, one probe not deleted, not "preflight incomplete".
func TestRunCmdPreflightUndeletedProbesLog(t *testing.T) {
	dir := t.TempDir()
	imgA := "registry.example/swebench/a@sha256:" + strings.Repeat("a", 64)
	manifest := filepath.Join(dir, "tasks.jsonl")
	if err := os.WriteFile(manifest, []byte(`{"instance_id":"a","repo":"r","image":"`+imgA+`","patch":"diff","eval_script":"#!/bin/sh\nexit 0","log_parser":"parse_log_pytest"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	plan := filepath.Join(dir, "image-placement.json")
	if err := os.WriteFile(plan, []byte(`{"schema_version":"v1","unpack_factor":1,"replication":1,
		"domains":[{"name":"d0","selector":{"ate-env/domain":"d0"},"nodes":2,"node_cache_bytes":0,"assigned_bytes":1,"image_count":1}],
		"images":[{"image":"`+imgA+`","domains":["d0"],"bytes_compressed":1,"bytes_unpacked":1}]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	// runLogged runs the command and returns the "the run goes on" lines of
	// its log, which goes to os.Stderr.
	runLogged := func(warmer *fakeWarmer, events string) []string {
		t.Helper()
		testBackendOverride = e2ePreflightBackend{fakeWarmer: warmer}
		logPath := filepath.Join(dir, filepath.Base(events)+".stderr")
		logFile, err := os.Create(logPath)
		if err != nil {
			t.Fatal(err)
		}
		stderr := os.Stderr
		os.Stderr = logFile
		err = runCmd([]string{"-dataset", manifest, "-mode", "eval", "-width", "1", "-trajectory", "workload-file-read-one", "-run-id", "pf-run-l", "-events-dir", events, "-placement", plan, "-preflight"})
		os.Stderr = stderr
		logFile.Close()
		if err != nil {
			t.Fatalf("run -preflight: %v, want the run to go on", err)
		}
		raw, err := os.ReadFile(logPath)
		if err != nil {
			t.Fatal(err)
		}
		var lines []string
		for _, line := range strings.Split(string(raw), "\n") {
			if strings.Contains(line, "the run goes on") {
				lines = append(lines, line)
			}
		}
		return lines
	}
	t.Cleanup(func() { testBackendOverride = nil })

	events := filepath.Join(dir, "run-leftover")
	lines := runLogged(&fakeWarmer{counter: map[string]int{}, nodes: map[string]string{}, failDeletes: 1}, events)
	cov, err := swebench.ReadPreflightCoverage(filepath.Join(events, "preflight-coverage.json"))
	if err != nil {
		t.Fatal(err)
	}
	if left := swebench.UndeletedProbes(cov); !cov.Complete || len(left) != 1 {
		t.Fatalf("coverage complete = %v, undeleted = %v; want complete with one probe left", cov.Complete, left)
	}
	if len(lines) != 1 || strings.Contains(lines[0], "preflight incomplete") || strings.Contains(lines[0], "cold first boots") ||
		!strings.Contains(lines[0], "preflight coverage complete") || !strings.Contains(lines[0], "1 probes not deleted and still holding slots") {
		t.Errorf("log of a complete pass with one probe left = %q, want one line: coverage complete, 1 probes not deleted", lines)
	}
	if raw, _ := os.ReadFile(filepath.Join(events, "events", "worker-0.jsonl")); !strings.Contains(string(raw), `"event":"run"`) {
		t.Errorf("the run did not go on after the pass:\n%s", raw)
	}

	// A pass that is short keeps the incomplete text.
	lines = runLogged(&fakeWarmer{counter: map[string]int{}, nodes: map[string]string{}, short: true}, filepath.Join(dir, "run-short"))
	if len(lines) != 1 || !strings.Contains(lines[0], "preflight incomplete") || !strings.Contains(lines[0], "cold first boots") || strings.Contains(lines[0], "not deleted") {
		t.Errorf("log of a short pass = %q, want the incomplete line", lines)
	}
	// A clean pass logs neither.
	if lines = runLogged(&fakeWarmer{counter: map[string]int{}, nodes: map[string]string{}}, filepath.Join(dir, "run-clean")); len(lines) != 0 {
		t.Errorf("log of a clean pass = %q, want no warning", lines)
	}
}

// preflightRunFixture writes a one-image manifest and its one-domain,
// two-node plan, and installs a fake warmer as the run's backend.
func preflightRunFixture(t *testing.T) (dir, manifest, plan string, warmer *fakeWarmer) {
	t.Helper()
	dir = t.TempDir()
	imgA := "registry.example/swebench/a@sha256:" + strings.Repeat("a", 64)
	manifest = filepath.Join(dir, "tasks.jsonl")
	if err := os.WriteFile(manifest, []byte(`{"instance_id":"a","repo":"r","image":"`+imgA+`","patch":"diff","eval_script":"#!/bin/sh\nexit 0","log_parser":"parse_log_pytest"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	plan = filepath.Join(dir, "image-placement.json")
	if err := os.WriteFile(plan, []byte(`{"schema_version":"v1","unpack_factor":1,"replication":1,
		"domains":[{"name":"d0","selector":{"ate-env/domain":"d0"},"nodes":2,"node_cache_bytes":0,"assigned_bytes":1,"image_count":1}],
		"images":[{"image":"`+imgA+`","domains":["d0"],"bytes_compressed":1,"bytes_unpacked":1}]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	warmer = &fakeWarmer{counter: map[string]int{}, nodes: map[string]string{}}
	testBackendOverride = e2ePreflightBackend{fakeWarmer: warmer}
	t.Cleanup(func() { testBackendOverride = nil })
	return dir, manifest, plan, warmer
}

// PW-39: the -preflight-* flags of run reach the pass, and without them the
// pass runs with the defaults of the preflight subcommand.
func TestRunCmdPreflightKnobs(t *testing.T) {
	dir, manifest, plan, warmer := preflightRunFixture(t)
	base := []string{"-dataset", manifest, "-mode", "eval", "-width", "1", "-trajectory", "workload-file-read-one", "-placement", plan, "-preflight"}

	if err := runCmd(append([]string{"-run-id", "pf-def", "-events-dir", filepath.Join(dir, "defaults")}, base...)); err != nil {
		t.Fatalf("run -preflight: %v", err)
	}
	if len(warmer.calls) != 1 || warmer.calls[0].ProbesPerNode != 2 || warmer.calls[0].MaxRounds != 3 || warmer.calls[0].ProbeTimeout != 10*time.Minute {
		t.Fatalf("default call = %+v, want 2 probes per node, 3 rounds, 10m", warmer.calls)
	}

	warmer.calls = nil
	if err := runCmd(append([]string{"-run-id", "pf-knobs", "-events-dir", filepath.Join(dir, "knobs"),
		"-preflight-probes-per-node", "1", "-preflight-max-rounds", "5", "-preflight-probe-timeout", "90s"}, base...)); err != nil {
		t.Fatalf("run -preflight with knobs: %v", err)
	}
	if len(warmer.calls) != 1 || warmer.calls[0].ProbesPerNode != 1 || warmer.calls[0].MaxRounds != 5 || warmer.calls[0].ProbeTimeout != 90*time.Second {
		t.Fatalf("call = %+v, want 1 probe per node, 5 rounds, 90s", warmer.calls)
	}

	// The golden timeout ends the wait: with a golden that never becomes
	// ready, the pass gives up after 30ms, not after the default 30 minutes,
	// probes the image (the wait policy) and the run goes on.
	warmer.pending = true
	warmer.calls = nil
	events := filepath.Join(dir, "golden-timeout")
	started := time.Now()
	if err := runCmd(append([]string{"-run-id", "pf-gold", "-events-dir", events, "-preflight-golden-timeout", "30ms"}, base...)); err != nil {
		t.Fatalf("run with a golden that stays pending: %v, want the run to go on", err)
	}
	if took := time.Since(started); took > time.Minute {
		t.Fatalf("the run took %s: -preflight-golden-timeout did not end the wait", took)
	}
	cov, err := swebench.ReadPreflightCoverage(filepath.Join(events, "preflight-coverage.json"))
	if err != nil {
		t.Fatal(err)
	}
	if cov.Complete || len(cov.Goldens) != 1 || cov.Goldens[0].State != "pending" || !strings.Contains(cov.Goldens[0].Error, "still pending after 30ms") {
		t.Errorf("coverage goldens = %+v, want one pending after the 30ms timeout", cov.Goldens)
	}
	if len(warmer.calls) != 1 {
		t.Errorf("warm calls = %d, want the image probed after the wait", len(warmer.calls))
	}

	// -preflight-golden reaches the pass: with skip the same golden is not
	// waited for, the image is probed at once and the run goes on.
	warmer.calls = nil
	events = filepath.Join(dir, "golden-skip")
	if err := runCmd(append([]string{"-run-id", "pf-skip", "-events-dir", events, "-preflight-golden", "skip"}, base...)); err != nil {
		t.Fatalf("run -preflight-golden skip: %v, want the run to go on", err)
	}
	cov, err = swebench.ReadPreflightCoverage(filepath.Join(events, "preflight-coverage.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(cov.Goldens) != 1 || cov.Goldens[0].Error != "golden not waited for" || len(warmer.calls) != 1 {
		t.Errorf("coverage goldens = %+v, warm calls = %d; want the golden not waited for and one call", cov.Goldens, len(warmer.calls))
	}
}

// PW-40: a -preflight-* flag without -preflight, and a value the warmer
// refuses, end run before it creates a file, also with -dry-run.
func TestRunCmdPreflightKnobsAreValidated(t *testing.T) {
	dir, manifest, plan, warmer := preflightRunFixture(t)
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"probes without -preflight", []string{"-preflight-probes-per-node", "1"}, "-preflight-probes-per-node needs -preflight"},
		{"rounds without -preflight", []string{"-preflight-max-rounds", "2"}, "-preflight-max-rounds needs -preflight"},
		{"probe timeout without -preflight", []string{"-preflight-probe-timeout", "1m"}, "-preflight-probe-timeout needs -preflight"},
		{"golden timeout without -preflight", []string{"-preflight-golden-timeout", "1m"}, "-preflight-golden-timeout needs -preflight"},
		{"policy without -preflight", []string{"-preflight-golden", "skip"}, "-preflight-golden needs -preflight"},
		{"zero probes", []string{"-preflight", "-preflight-probes-per-node", "0"}, "must be at least 1"},
		{"nine probes", []string{"-preflight", "-preflight-probes-per-node", "9"}, "9 probes per node exceed"},
		{"zero rounds", []string{"-preflight", "-preflight-max-rounds", "0"}, "must be at least 1"},
		{"eleven rounds", []string{"-preflight", "-preflight-max-rounds", "11"}, "11 rounds exceed"},
		{"zero probe timeout", []string{"-preflight", "-preflight-probe-timeout", "0s"}, "must be positive"},
		{"negative golden timeout", []string{"-preflight", "-preflight-golden-timeout", "-1s"}, "must be positive"},
		{"unknown policy", []string{"-preflight", "-preflight-golden", "never"}, `golden policy "never"`},
		{"empty policy", []string{"-preflight", "-preflight-golden", ""}, "-preflight-golden must be wait, skip or fail"},
	} {
		for _, dry := range []bool{false, true} {
			events := filepath.Join(dir, strings.ReplaceAll(tc.name, " ", "-"), fmt.Sprint(dry))
			args := append([]string{"-dataset", manifest, "-mode", "eval", "-width", "1", "-run-id", "pf-val", "-events-dir", events, "-placement", plan}, tc.args...)
			if dry {
				args = append(args, "-dry-run")
			}
			if err := runCmd(args); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("%s (dry run %v): err = %v, want %q", tc.name, dry, err, tc.want)
			}
			if _, err := os.Stat(events); err == nil {
				t.Errorf("%s (dry run %v): the refused run created %s", tc.name, dry, events)
			}
		}
	}
	if len(warmer.calls) != 0 {
		t.Errorf("warm calls = %d, want none from a refused run", len(warmer.calls))
	}
}

// PW-40: a refused -preflight-* flag leaves no schedule file either. A steps
// run with -resolve-out writes the resolved schedule before it starts.
func TestRunCmdPreflightKnobsAreValidatedBeforeTheScheduleIsWritten(t *testing.T) {
	dir, manifest, plan, warmer := preflightRunFixture(t)
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"probes without -preflight", []string{"-preflight-probes-per-node", "1"}, "-preflight-probes-per-node needs -preflight"},
		{"zero rounds", []string{"-preflight", "-preflight-max-rounds", "0"}, "must be at least 1"},
		{"nine probes", []string{"-preflight", "-preflight-probes-per-node", "9"}, "9 probes per node exceed"},
		{"unknown policy", []string{"-preflight", "-preflight-golden", "never"}, `golden policy "never"`},
	} {
		for _, dry := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/dry=%v", tc.name, dry), func(t *testing.T) {
				sub := filepath.Join(dir, strings.ReplaceAll(tc.name, " ", "-"), fmt.Sprint(dry))
				if err := os.MkdirAll(sub, 0o755); err != nil {
					t.Fatal(err)
				}
				sched := filepath.Join(sub, "sched.json")
				events := filepath.Join(sub, "events")
				args := append([]string{"-dataset", manifest, "-mode", "steps", "-steps", "1", "-rollouts", "1", "-width", "1", "-run-id", "pf-sched",
					"-events-dir", events, "-placement", plan, "-resolve-out", sched}, tc.args...)
				if dry {
					args = append(args, "-dry-run")
				}
				if err := runCmd(args); err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Errorf("err = %v, want %q", err, tc.want)
				}
				for _, path := range []string{sched, events} {
					if _, err := os.Stat(path); err == nil {
						t.Errorf("the refused run created %s", path)
					}
				}
			})
		}
	}
	if len(warmer.calls) != 0 {
		t.Errorf("warm calls = %d, want none from a refused run", len(warmer.calls))
	}
}

// PW-40: the same refusals come before run -convert-trace writes the
// converted trace, with a dataset (the run would follow) and without one
// (the command would only convert). The upper bounds and the golden policy
// are the warmer's own limits, read through swebench.ValidatePreflightKnobs.
func TestRunCmdPreflightKnobsAreValidatedBeforeTheTraceIsConverted(t *testing.T) {
	dir, manifest, plan, warmer := preflightRunFixture(t)
	trace := filepath.Join(dir, "trace.jsonl")
	const digest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	lines := strings.Join([]string{
		`{"schema_version":"v1","ts":"2026-10-22T12:00:00.005Z","job":"grpo","step":1,"env":"sb-1","instance":"inst-1","image":"reg/img@` + digest + `","op":"create","dur_ms":5,"ok":true}`,
		`{"schema_version":"v1","ts":"2026-10-22T12:00:00.045Z","job":"grpo","step":1,"env":"sb-1","instance":"inst-1","op":"exec","command":["pytest","-q"],"dur_ms":10,"exit":0,"ok":true}`,
		`{"schema_version":"v1","ts":"2026-10-22T12:00:00.050Z","job":"grpo","step":1,"env":"sb-1","instance":"inst-1","op":"delete","dur_ms":5,"ok":true}`,
	}, "\n") + "\n"
	if err := os.WriteFile(trace, []byte(lines), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"probes without -preflight", []string{"-placement", plan, "-preflight-probes-per-node", "1"}, "-preflight-probes-per-node needs -preflight"},
		{"zero rounds", []string{"-placement", plan, "-preflight", "-preflight-max-rounds", "0"}, "must be at least 1"},
		{"nine probes", []string{"-placement", plan, "-preflight", "-preflight-probes-per-node", "9"}, "9 probes per node exceed"},
		{"unknown policy", []string{"-placement", plan, "-preflight", "-preflight-golden", "never"}, `golden policy "never"`},
		{"eleven rounds", []string{"-placement", plan, "-preflight", "-preflight-max-rounds", "11"}, "11 rounds exceed"},
		{"policy in upper case", []string{"-placement", plan, "-preflight", "-preflight-golden", "WAIT"}, `golden policy "WAIT"`},
		{"no placement", []string{"-preflight"}, "-preflight needs -placement"},
	} {
		for _, withDataset := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/dataset=%v", tc.name, withDataset), func(t *testing.T) {
				out := filepath.Join(dir, strings.ReplaceAll(tc.name, " ", "-"), fmt.Sprint(withDataset), "trace-out")
				args := []string{"-convert-trace", trace, "-trace-out", out}
				if withDataset {
					args = append(args, "-dataset", manifest)
				}
				args = append(args, tc.args...)
				if err := runCmd(args); err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Errorf("err = %v, want %q", err, tc.want)
				}
				if _, err := os.Stat(out); err == nil {
					t.Errorf("the refused run created %s", out)
				}
			})
		}
	}
	if len(warmer.calls) != 0 {
		t.Errorf("warm calls = %d, want none from a refused run", len(warmer.calls))
	}
}

// PW-43: with -preflight-golden fail, a golden that is not ready ends run
// before the first task, after the coverage file is written.
func TestRunCmdPreflightGoldenFailEndsTheRun(t *testing.T) {
	dir, manifest, plan, warmer := preflightRunFixture(t)
	warmer.pending = true
	events := filepath.Join(dir, "run")
	err := runCmd([]string{"-dataset", manifest, "-mode", "eval", "-width", "1", "-trajectory", "workload-file-read-one", "-run-id", "pf-fail", "-events-dir", events, "-placement", plan,
		"-preflight", "-preflight-golden", "fail", "-preflight-golden-timeout", "20ms"})
	if !errors.Is(err, swebench.ErrGoldenNotReady) {
		t.Fatalf("err = %v, want the command to end with ErrGoldenNotReady", err)
	}
	cov, cerr := swebench.ReadPreflightCoverage(filepath.Join(events, "preflight-coverage.json"))
	if cerr != nil {
		t.Fatalf("the coverage file was not written: %v", cerr)
	}
	if cov.Complete || len(cov.Domains) != 1 || len(cov.Domains[0].Images) != 1 || cov.Domains[0].Images[0].Error != "golden not ready" {
		t.Errorf("coverage = %+v, want the pair short with golden not ready", cov)
	}
	if len(warmer.calls) != 0 {
		t.Errorf("warm calls = %d, want none for an image whose golden is not ready", len(warmer.calls))
	}
	// No task ran: the run's shard has no event.
	shards, _ := filepath.Glob(filepath.Join(events, "events", "*.jsonl"))
	for _, shard := range shards {
		if raw, _ := os.ReadFile(shard); len(bytes.TrimSpace(raw)) != 0 {
			t.Errorf("the run recorded events after a refused pre-flight:\n%s", raw)
		}
	}

	// With the golden ready, the same command runs.
	warmer.pending = false
	if err := runCmd([]string{"-dataset", manifest, "-mode", "eval", "-width", "1", "-trajectory", "workload-file-read-one", "-run-id", "pf-ok", "-events-dir", filepath.Join(dir, "ok"), "-placement", plan,
		"-preflight", "-preflight-golden", "fail"}); err != nil {
		t.Fatalf("run with a ready golden: %v", err)
	}
}

// PW-42, on the command: preflight -golden skip probes at once and records
// the golden as pending; an unknown policy is refused.
func TestPreflightCmdGoldenPolicy(t *testing.T) {
	dir, _, plan, warmer := preflightRunFixture(t)
	warmer.pending = true
	testPreflightBackend = warmer
	t.Cleanup(func() { testPreflightBackend = nil })
	events := filepath.Join(dir, "skip")
	var stderr bytes.Buffer
	err := preflightCmd([]string{"-plan", plan, "-events-dir", events, "-run-id", "pf-s", "-golden", "skip", "-golden-timeout", "1h", "-golden-poll", "1h"}, &stderr)
	if err == nil || !strings.Contains(err.Error(), "1 goldens not ready") {
		t.Fatalf("preflight -golden skip: err = %v, want an incomplete pass\n%s", err, stderr.String())
	}
	cov, cerr := swebench.ReadPreflightCoverage(filepath.Join(events, "preflight-coverage.json"))
	if cerr != nil {
		t.Fatal(cerr)
	}
	if len(cov.Goldens) != 1 || cov.Goldens[0].Error != "golden not waited for" || len(cov.Domains) != 1 || !cov.Domains[0].Complete {
		t.Errorf("coverage = %+v, want the golden not waited for and the domain covered", cov)
	}
	if err := preflightCmd([]string{"-plan", plan, "-events-dir", filepath.Join(dir, "bad"), "-golden", "never"}, &stderr); err == nil || !strings.Contains(err.Error(), `-golden must be wait, skip or fail, got "never"`) {
		t.Errorf("preflight -golden never: err = %v, want a refusal", err)
	}
	if err := preflightCmd([]string{"-plan", plan, "-events-dir", filepath.Join(dir, "empty"), "-golden", ""}, &stderr); err == nil || !strings.Contains(err.Error(), "-golden must be wait, skip or fail") {
		t.Errorf("preflight -golden with no value: err = %v, want a refusal", err)
	}
}

// An unknown -golden is refused with the other flag checks, before the
// command reads the auth token or dials the API.
func TestPreflightCmdRefusesAnUnknownGoldenBeforeAuth(t *testing.T) {
	dir, _, plan, _ := preflightRunFixture(t)
	testPreflightBackend = nil
	var stderr bytes.Buffer
	err := preflightCmd([]string{"-plan", plan, "-events-dir", filepath.Join(dir, "bad"), "-golden", "never",
		"-auth-token-file", filepath.Join(dir, "no-such-token")}, &stderr)
	if err == nil || !strings.Contains(err.Error(), "-golden must be wait, skip or fail") {
		t.Errorf("preflight -golden never: err = %v, want the -golden refusal before the token file is read", err)
	}
}

// PW-52: the preflight subcommand refuses a knob of zero or less, as run
// -preflight does, before it reads the plan, reads the token or creates a
// file.
func TestPreflightCmdRefusesAKnobBelowItsRange(t *testing.T) {
	dir, _, plan, warmer := preflightRunFixture(t)
	// The refusals run with no backend, and with a plan and a token file
	// that do not exist: a check that moved below the read of one of them
	// fails on the missing file, not on the flag.
	testPreflightBackend = nil
	t.Cleanup(func() { testPreflightBackend = nil })
	noPlan := filepath.Join(dir, "no-such-plan.json")
	noToken := filepath.Join(dir, "no-such-token")
	for _, tc := range []struct {
		flag, value, want string
	}{
		{"-probes-per-node", "0", "-probes-per-node must be at least 1, got 0"},
		{"-probes-per-node", "-1", "-probes-per-node must be at least 1, got -1"},
		{"-max-rounds", "0", "-max-rounds must be at least 1, got 0"},
		{"-max-rounds", "-1", "-max-rounds must be at least 1, got -1"},
		{"-image-concurrency", "0", "-image-concurrency must be at least 1, got 0"},
		{"-image-concurrency", "-1", "-image-concurrency must be at least 1, got -1"},
		{"-probe-timeout", "0s", "-probe-timeout must be positive, got 0s"},
		{"-probe-timeout", "-1ns", "-probe-timeout must be positive, got -1ns"},
		{"-golden-timeout", "0s", "-golden-timeout must be positive, got 0s"},
		{"-golden-timeout", "-1s", "-golden-timeout must be positive, got -1s"},
		{"-golden-poll", "0s", "-golden-poll must be positive, got 0s"},
		{"-golden-poll", "-1ns", "-golden-poll must be positive, got -1ns"},
		// Above the range: the warmer's limits, read before the plan too.
		{"-probes-per-node", "9", "preflight: 9 probes per node exceed the 8 ate-env-api takes"},
		{"-max-rounds", "11", "preflight: 11 rounds exceed the 10 ate-env-api takes"},
	} {
		events := filepath.Join(dir, strings.TrimPrefix(tc.flag, "-")+tc.value)
		var stderr bytes.Buffer
		err := preflightCmd([]string{"-plan", noPlan, "-auth-token-file", noToken, "-events-dir", events, tc.flag, tc.value}, &stderr)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("preflight %s %s: err = %v, want %q", tc.flag, tc.value, err, tc.want)
		}
		if _, err := os.Stat(events); err == nil {
			t.Errorf("preflight %s %s: the refused pass created %s", tc.flag, tc.value, events)
		}
	}
	// The lowest and highest values of the bounded knobs run and reach the
	// warmer on the fixture's plan and backend.
	testPreflightBackend = warmer
	var stderr bytes.Buffer
	if err := preflightCmd([]string{"-plan", plan, "-events-dir", filepath.Join(dir, "min"), "-probes-per-node", "1", "-max-rounds", "1",
		"-image-concurrency", "1", "-probe-timeout", "1ns", "-golden-timeout", "1ns", "-golden-poll", "1ns"}, &stderr); err != nil {
		t.Fatalf("preflight with each knob at its lowest value: %v", err)
	}
	if len(warmer.calls) != 1 || warmer.calls[0].ProbesPerNode != 1 || warmer.calls[0].MaxRounds != 1 || warmer.calls[0].ProbeTimeout != time.Nanosecond {
		t.Errorf("lowest-knob call = %+v, want 1 probe/node, 1 round, 1ns timeout", warmer.calls)
	}
	warmer.calls = nil
	if err := preflightCmd([]string{"-plan", plan, "-events-dir", filepath.Join(dir, "max"), "-probes-per-node", "8", "-max-rounds", "10",
		"-image-concurrency", "4", "-probe-timeout", "50ms", "-golden-timeout", "50ms", "-golden-poll", "1ms"}, &stderr); err != nil {
		t.Fatalf("preflight with probes and rounds at their upper bounds: %v", err)
	}
	if len(warmer.calls) != 1 || warmer.calls[0].ProbesPerNode != 8 || warmer.calls[0].MaxRounds != 10 || warmer.calls[0].ProbeTimeout != 50*time.Millisecond {
		t.Errorf("upper-bound call = %+v, want 8 probes/node, 10 rounds, 50ms timeout", warmer.calls)
	}

	// -golden-timeout, -golden-poll and -image-concurrency reach the warmer.
	warmer.pending = true
	warmer.calls = nil
	timeoutEvents := filepath.Join(dir, "golden-timeout")
	if err := preflightCmd([]string{"-plan", plan, "-events-dir", timeoutEvents, "-golden-timeout", "20ms", "-golden-poll", "1h"}, &stderr); err == nil {
		t.Errorf("preflight with a stalled golden: got nil error, want incomplete coverage")
	}
	if cov, err := swebench.ReadPreflightCoverage(filepath.Join(timeoutEvents, "preflight-coverage.json")); err != nil || len(cov.Goldens) != 1 || !strings.Contains(cov.Goldens[0].Error, "still pending after 20ms") {
		t.Errorf("coverage = %+v, err = %v; want golden pending after 20ms", cov, err)
	}
	warmer.pending = true
	warmer.readyOnPoll = true
	if err := preflightCmd([]string{"-plan", plan, "-events-dir", filepath.Join(dir, "golden-poll"), "-golden-timeout", "1h", "-golden-poll", "5ms"}, &stderr); err != nil {
		t.Errorf("preflight -golden-poll 5ms: %v", err)
	}
	warmer.readyOnPoll = false
	warmer.pending = false

	twoImgPlan := filepath.Join(dir, "two-images.json")
	imgA := "registry.example/swebench/a@sha256:" + strings.Repeat("a", 64)
	imgB := "registry.example/swebench/b@sha256:" + strings.Repeat("b", 64)
	if err := os.WriteFile(twoImgPlan, []byte(`{"schema_version":"v1","unpack_factor":1,"replication":1,
		"domains":[{"name":"d0","selector":{"ate-env/domain":"d0"},"nodes":2,"node_cache_bytes":0,"assigned_bytes":2,"image_count":2}],
		"images":[{"image":"`+imgA+`","domains":["d0"],"bytes_compressed":1,"bytes_unpacked":1},
		{"image":"`+imgB+`","domains":["d0"],"bytes_compressed":1,"bytes_unpacked":1}]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	bothIn := make(chan struct{})
	var bothOnce sync.Once
	warmer.inFlight, warmer.maxInFlight = 0, 0
	warmer.onWarm = func(cur int) {
		if cur >= 2 {
			bothOnce.Do(func() { close(bothIn) })
			return
		}
		select {
		case <-bothIn:
		case <-time.After(time.Second):
		}
	}
	if err := preflightCmd([]string{"-plan", twoImgPlan, "-events-dir", filepath.Join(dir, "conc-2"), "-image-concurrency", "2"}, &stderr); err != nil {
		t.Fatalf("preflight -image-concurrency 2: %v", err)
	}
	if warmer.maxInFlight != 2 {
		t.Errorf("maxInFlight with -image-concurrency 2 = %d, want 2", warmer.maxInFlight)
	}
	warmer.inFlight, warmer.maxInFlight = 0, 0
	warmer.onWarm = func(int) {
		for range 128 {
			runtime.Gosched()
		}
	}
	if err := preflightCmd([]string{"-plan", twoImgPlan, "-events-dir", filepath.Join(dir, "conc-1"), "-image-concurrency", "1"}, &stderr); err != nil {
		t.Fatalf("preflight -image-concurrency 1: %v", err)
	}
	warmer.onWarm = nil
	if warmer.maxInFlight != 1 {
		t.Errorf("maxInFlight with -image-concurrency 1 = %d, want 1", warmer.maxInFlight)
	}
}

// PW-52, PW-40, PW-41: property over the full knob space of swebench-loader
// preflight. A tuple is accepted iff probes-per-node is in [1, 8], max-rounds
// in [1, 10], image-concurrency >= 1, all three durations > 0, and -golden is
// wait, skip or fail. Rejected tuples fail with an error naming the rejected
// flag and value before the plan or auth token file is read and create no
// files under any output flag mode (including default CWD coverage with -out);
// accepted tuples forward all knobs to the warmer; and the five shared knobs
// agree with run -preflight -dry-run.
func TestPropPreflightCmdKnobs(t *testing.T) {
	dir, manifest, plan, warmer := preflightRunFixture(t)
	cwd := filepath.Join(dir, "cwd")
	if err := os.MkdirAll(cwd, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Chdir(cwd)

	imgA := "registry.example/swebench/a@sha256:" + strings.Repeat("a", 64)
	imgB := "registry.example/swebench/b@sha256:" + strings.Repeat("b", 64)
	twoImgDataset := filepath.Join(dir, "two-dataset.jsonl")
	if err := os.WriteFile(twoImgDataset, []byte(
		`{"instance_id":"i1","image":"`+imgA+`"}`+"\n"+
			`{"instance_id":"i2","image":"`+imgB+`"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	_ = manifest
	twoImgPlan := filepath.Join(dir, "two-images.json")
	if err := os.WriteFile(twoImgPlan, []byte(`{"schema_version":"v1","unpack_factor":1,"replication":1,
		"domains":[{"name":"d0","selector":{"ate-env/domain":"d0"},"nodes":2,"node_cache_bytes":0,"assigned_bytes":2,"image_count":2}],
		"images":[{"image":"`+imgA+`","domains":["d0"],"bytes_compressed":1,"bytes_unpacked":1},
		{"image":"`+imgB+`","domains":["d0"],"bytes_compressed":1,"bytes_unpacked":1}]}`), 0o644); err != nil {
		t.Fatal(err)
	}

	noPlan := filepath.Join(dir, "no-such-plan.json")
	noToken := filepath.Join(dir, "no-such-token")
	t.Cleanup(func() {
		warmer.onWarm = nil
		warmer.settleAfterPolls = 0
		warmer.pending = false
		testPreflightBackend = nil
	})

	validProbes := rapid.OneOf(rapid.SampledFrom([]int{1, 8}), rapid.IntRange(1, 8))
	badProbes := rapid.OneOf(rapid.Just(0), rapid.IntRange(-100, -1), rapid.Just(9), rapid.IntRange(9, 100))
	validRounds := rapid.OneOf(rapid.SampledFrom([]int{1, 10}), rapid.IntRange(1, 10))
	badRounds := rapid.OneOf(rapid.Just(0), rapid.IntRange(-100, -1), rapid.Just(11), rapid.IntRange(11, 100))
	validConc := rapid.OneOf(rapid.SampledFrom([]int{1, 2, 16}), rapid.IntRange(1, 16))
	badConc := rapid.OneOf(rapid.Just(0), rapid.IntRange(-100, -1))
	validDur := rapid.OneOf(
		rapid.SampledFrom([]time.Duration{time.Nanosecond, time.Microsecond, time.Millisecond, 2 * time.Millisecond, time.Second}),
		rapid.Custom(func(rt *rapid.T) time.Duration {
			return time.Duration(rapid.Int64Range(1, int64(time.Minute)).Draw(rt, "pos_ns"))
		}),
	)
	badDur := rapid.OneOf(
		rapid.Just(time.Duration(0)),
		rapid.SampledFrom([]time.Duration{-time.Nanosecond, -time.Millisecond, -time.Second}),
		rapid.Custom(func(rt *rapid.T) time.Duration {
			return time.Duration(rapid.Int64Range(-int64(time.Hour), -1).Draw(rt, "neg_ns"))
		}),
	)
	validGolden := rapid.SampledFrom([]string{swebench.GoldenPolicyWait, swebench.GoldenPolicySkip, swebench.GoldenPolicyFail})
	badGolden := rapid.OneOf(
		rapid.SampledFrom([]string{"", "never", "WAIT", "SKIP", "FAIL", " wait", "wait "}),
		rapid.StringMatching(`^[A-Z][a-zA-Z]{0,5}$`),
	)

	caseSeq := 0
	rapid.Check(t, func(rt *rapid.T) {
		caseSeq++
		shape := rapid.SampledFrom([]string{"valid", "one_bad", "any"}).Draw(rt, "shape")

		var (
			probes     int
			rounds     int
			conc       int
			probeTO    time.Duration
			goldenTO   time.Duration
			poll       time.Duration
			golden     string
			wantErrSub string
		)
		switch shape {
		case "valid":
			probes = validProbes.Draw(rt, "probes")
			rounds = validRounds.Draw(rt, "rounds")
			conc = validConc.Draw(rt, "conc")
			probeTO = validDur.Draw(rt, "probeTimeout")
			goldenTO = validDur.Draw(rt, "goldenTimeout")
			poll = validDur.Draw(rt, "goldenPoll")
			golden = validGolden.Draw(rt, "golden")
		case "one_bad":
			probes = validProbes.Draw(rt, "probes")
			rounds = validRounds.Draw(rt, "rounds")
			conc = validConc.Draw(rt, "conc")
			probeTO = validDur.Draw(rt, "probeTimeout")
			goldenTO = validDur.Draw(rt, "goldenTimeout")
			poll = validDur.Draw(rt, "goldenPoll")
			golden = validGolden.Draw(rt, "golden")
			switch rapid.SampledFrom([]string{"probes", "rounds", "conc", "probeTimeout", "goldenTimeout", "goldenPoll", "golden"}).Draw(rt, "badKnob") {
			case "probes":
				probes = badProbes.Draw(rt, "badProbes")
				if probes < 1 {
					wantErrSub = fmt.Sprintf("-probes-per-node must be at least 1, got %d", probes)
				} else {
					wantErrSub = fmt.Sprintf("preflight: %d probes per node exceed the 8 ate-env-api takes", probes)
				}
			case "rounds":
				rounds = badRounds.Draw(rt, "badRounds")
				if rounds < 1 {
					wantErrSub = fmt.Sprintf("-max-rounds must be at least 1, got %d", rounds)
				} else {
					wantErrSub = fmt.Sprintf("preflight: %d rounds exceed the 10 ate-env-api takes", rounds)
				}
			case "conc":
				conc = badConc.Draw(rt, "badConc")
				wantErrSub = fmt.Sprintf("-image-concurrency must be at least 1, got %d", conc)
			case "probeTimeout":
				probeTO = badDur.Draw(rt, "badProbeTimeout")
				wantErrSub = fmt.Sprintf("-probe-timeout must be positive, got %s", probeTO)
			case "goldenTimeout":
				goldenTO = badDur.Draw(rt, "badGoldenTimeout")
				wantErrSub = fmt.Sprintf("-golden-timeout must be positive, got %s", goldenTO)
			case "goldenPoll":
				poll = badDur.Draw(rt, "badGoldenPoll")
				wantErrSub = fmt.Sprintf("-golden-poll must be positive, got %s", poll)
			case "golden":
				golden = badGolden.Draw(rt, "badGolden")
				wantErrSub = fmt.Sprintf("-golden must be wait, skip or fail, got %q", golden)
			}
		default:
			probes = rapid.OneOf(validProbes, badProbes).Draw(rt, "probes")
			rounds = rapid.OneOf(validRounds, badRounds).Draw(rt, "rounds")
			conc = rapid.OneOf(validConc, badConc).Draw(rt, "conc")
			probeTO = rapid.OneOf(validDur, badDur).Draw(rt, "probeTimeout")
			goldenTO = rapid.OneOf(validDur, badDur).Draw(rt, "goldenTimeout")
			poll = rapid.OneOf(validDur, badDur).Draw(rt, "goldenPoll")
			golden = rapid.OneOf(validGolden, badGolden).Draw(rt, "golden")
		}

		outMode := rapid.SampledFrom([]string{"events-dir", "events-subdir", "out-files", "out-only"}).Draw(rt, "outMode")
		sub := filepath.Join(dir, fmt.Sprintf("prop-%d", caseSeq))
		cwdCov := filepath.Join(cwd, "preflight-coverage.json")
		var outFlags []string
		var covPath string
		switch outMode {
		case "events-dir":
			evDir := filepath.Join(sub, "run")
			outFlags = []string{"-events-dir", evDir}
			covPath = filepath.Join(evDir, "preflight-coverage.json")
		case "events-subdir":
			outFlags = []string{"-events-dir", filepath.Join(sub, "events")}
			covPath = filepath.Join(sub, "preflight-coverage.json")
		case "out-files":
			covPath = filepath.Join(sub, "cov.json")
			outFlags = []string{"-out", filepath.Join(sub, "pf.jsonl"), "-coverage-out", covPath}
		default:
			covPath = cwdCov
			outFlags = []string{"-out", filepath.Join(sub, "pf.jsonl")}
		}

		knobFlags := []string{
			"-probes-per-node", fmt.Sprint(probes),
			"-max-rounds", fmt.Sprint(rounds),
			"-image-concurrency", fmt.Sprint(conc),
			"-probe-timeout", probeTO.String(),
			"-golden-timeout", goldenTO.String(),
			"-golden-poll", poll.String(),
			"-golden", golden,
		}

		policyOK := golden == swebench.GoldenPolicyWait || golden == swebench.GoldenPolicySkip || golden == swebench.GoldenPolicyFail
		wantValid := policyOK &&
			probes >= 1 && probes <= 8 &&
			rounds >= 1 && rounds <= 10 &&
			conc >= 1 &&
			probeTO > 0 && goldenTO > 0 && poll > 0

		var stderr bytes.Buffer
		if !wantValid {
			testPreflightBackend = nil
			args := append([]string{"-plan", noPlan, "-auth-token-file", noToken}, append(outFlags, knobFlags...)...)
			err := preflightCmd(args, &stderr)
			if err == nil {
				rt.Fatalf("invalid knobs accepted: %v", args)
			}
			if strings.Contains(err.Error(), "no-such-plan") || strings.Contains(err.Error(), "no-such-token") {
				rt.Fatalf("invalid knobs read plan or token before refusing (%v): %v", args, err)
			}
			if wantErrSub != "" && !strings.Contains(err.Error(), wantErrSub) {
				rt.Fatalf("err = %q, want substring %q (args=%v)", err.Error(), wantErrSub, args)
			}
			if _, statErr := os.Stat(sub); !errors.Is(statErr, os.ErrNotExist) {
				rt.Fatalf("refused pass created %s (stat err = %v)", sub, statErr)
			}
			if _, statErr := os.Stat(cwdCov); !errors.Is(statErr, os.ErrNotExist) {
				rt.Fatalf("refused pass created %s in working directory", cwdCov)
			}
		} else {
			warmer.pending = false
			warmer.settleAfterPolls = 0
			warmer.calls = nil
			warmer.inFlight, warmer.maxInFlight = 0, 0
			bothIn := make(chan struct{})
			var bothOnce sync.Once
			if conc >= 2 {
				warmer.onWarm = func(cur int) {
					if cur >= 2 {
						bothOnce.Do(func() { close(bothIn) })
						return
					}
					select {
					case <-bothIn:
					case <-time.After(time.Second):
					}
				}
			} else {
				warmer.onWarm = func(int) {
					for range 128 {
						runtime.Gosched()
					}
				}
			}
			testPreflightBackend = warmer
			args := append([]string{"-plan", twoImgPlan}, append(outFlags, knobFlags...)...)
			err := preflightCmd(args, &stderr)
			warmer.onWarm = nil
			if err != nil {
				rt.Fatalf("valid knobs rejected (%v): %v", args, err)
			}
			if len(warmer.calls) != 2 {
				rt.Fatalf("warm calls = %d, want 2", len(warmer.calls))
			}
			for _, got := range warmer.calls {
				if got.ProbesPerNode != probes || got.MaxRounds != rounds || got.ProbeTimeout != probeTO {
					rt.Fatalf("warm call = %+v, want probes=%d rounds=%d probeTimeout=%s", got, probes, rounds, probeTO)
				}
			}
			wantInFlight := min(conc, 2)
			if warmer.maxInFlight != wantInFlight {
				rt.Fatalf("maxInFlight = %d, want %d (conc=%d)", warmer.maxInFlight, wantInFlight, conc)
			}
			if cov, cerr := swebench.ReadPreflightCoverage(covPath); cerr != nil || cov.Validate() != nil || !cov.Complete {
				rt.Fatalf("coverage at %s: cov=%+v err=%v", covPath, cov, cerr)
			}
			if outMode == "out-only" {
				if err := os.Remove(cwdCov); err != nil {
					rt.Fatal(err)
				}
			}

			// Verify -golden-timeout reaches the warmer on short valid timeouts:
			// with settleAfterPolls=2 and poll >= 2ms, a <= 1ms timeout gives up
			// before the second poll settles the golden.
			if golden != swebench.GoldenPolicySkip && goldenTO <= time.Millisecond && poll >= 2*time.Millisecond && poll <= 10*time.Millisecond {
				pendDir := filepath.Join(dir, fmt.Sprintf("pend-%d", caseSeq))
				warmer.pending = true
				warmer.polls = 0
				warmer.settleAfterPolls = 2
				pArgs := append([]string{"-plan", plan, "-events-dir", pendDir}, knobFlags...)
				pErr := preflightCmd(pArgs, &stderr)
				warmer.settleAfterPolls = 0
				warmer.pending = false
				if pErr == nil {
					rt.Fatalf("stalled golden with -golden-timeout %s settled ready (args=%v)", goldenTO, pArgs)
				}
				pCov, cerr := swebench.ReadPreflightCoverage(filepath.Join(pendDir, "preflight-coverage.json"))
				if cerr != nil || len(pCov.Goldens) == 0 || !strings.Contains(pCov.Goldens[0].Error, "still pending after "+goldenTO.String()) {
					rt.Fatalf("pending coverage = %+v err = %v, want golden pending after %s", pCov, cerr, goldenTO)
				}
			}
		}

		// Differential parity with run -preflight on the five shared knobs.
		if conc >= 1 && poll > 0 {
			runSub := filepath.Join(dir, fmt.Sprintf("run-%d", caseSeq))
			runArgs := []string{
				"-dataset", twoImgDataset, "-mode", "eval", "-width", "1", "-trajectory", "workload-file-read-one", "-run-id", "pf-par",
				"-events-dir", runSub, "-placement", twoImgPlan, "-dry-run", "-preflight",
				"-preflight-probes-per-node", fmt.Sprint(probes),
				"-preflight-max-rounds", fmt.Sprint(rounds),
				"-preflight-probe-timeout", probeTO.String(),
				"-preflight-golden-timeout", goldenTO.String(),
				"-preflight-golden", golden,
			}
			if !wantValid {
				runArgs = append(runArgs, "-auth-token-file", noToken)
			}
			runErr := runCmd(runArgs)
			if (runErr == nil) != wantValid {
				rt.Fatalf("run -preflight parity mismatch (wantValid=%v): runErr=%v args=%v", wantValid, runErr, runArgs)
			}
			if !wantValid {
				if strings.Contains(runErr.Error(), "no-such-token") {
					rt.Fatalf("run -preflight read -auth-token-file before refusing (%v): %v", runArgs, runErr)
				}
				if _, statErr := os.Stat(runSub); !errors.Is(statErr, os.ErrNotExist) {
					rt.Fatalf("refused run -preflight created %s (stat err = %v)", runSub, statErr)
				}
			}
		}
	})
}

// TestPreflightVerdict covers what run -preflight does with the pass's
// outcome; the cancel that lands after the pass returned without an error
// cannot be timed through runCmd.
func TestPreflightVerdict(t *testing.T) {
	short := &schema.PreflightCoverage{}
	complete := &schema.PreflightCoverage{Complete: true}
	leftover := func(complete bool, ids ...string) *schema.PreflightCoverage {
		return &schema.PreflightCoverage{Complete: complete, Domains: []schema.DomainCoverage{{Images: []schema.ImageCoverage{{Complete: complete, UndeletedProbes: ids}}}}}
	}
	incomplete := errors.New("pre-flight incomplete: d0 short")
	undeleted := errors.New("pre-flight complete, 2 probes left undeleted (first: pf-x-0-0-1-0); sweep them with ate-env delete")
	const coldBoots = "preflight incomplete; the run goes on and pays cold first boots where it is short"
	for _, tc := range []struct {
		name     string
		ctxErr   error
		coverage *schema.PreflightCoverage
		perr     error
		want     string // "" = the run goes on
		warn     string // the whole warning of a run that goes on
	}{
		{name: "complete", coverage: complete},
		{name: "incomplete, coverage written", coverage: short, perr: incomplete, warn: coldBoots},
		{name: "complete, probes left", coverage: leftover(true, "pf-x-0-0-1-0", "pf-x-0-0-1-1"), perr: undeleted,
			warn: "preflight coverage complete; 2 probes not deleted and still holding slots; the run goes on"},
		{name: "incomplete, probes left", coverage: leftover(false, "pf-x-0-0-1-0"), perr: incomplete,
			warn: coldBoots + "; 1 probes not deleted and still holding slots"},
		{name: "complete, an error that names no probe", coverage: complete, perr: errors.New("other"),
			warn: "preflight returned an error with a complete coverage; the run goes on"},
		{name: "golden policy fail, a golden not ready", coverage: short, perr: fmt.Errorf("%w: %w", swebench.ErrGoldenNotReady, incomplete),
			want: "-preflight: golden policy fail: a golden is not ready: pre-flight incomplete: d0 short"},
		{name: "golden policy fail, probes left", coverage: leftover(false, "pf-x-0-0-1-0"), perr: fmt.Errorf("%w: %w", swebench.ErrGoldenNotReady, incomplete),
			want: "-preflight: golden policy fail: a golden is not ready: pre-flight incomplete: d0 short"},
		{name: "no coverage", perr: errors.New("writing coverage to x: denied"), want: "-preflight: writing coverage to x: denied"},
		{name: "no coverage, no error", want: "-preflight: no coverage"},
		{name: "cancelled during the pass", ctxErr: context.Canceled, coverage: short, perr: context.Canceled, want: "-preflight: context canceled"},
		{name: "cancelled after a complete pass", ctxErr: context.Canceled, coverage: complete, want: "-preflight: context canceled"},
		{name: "cancelled, probes left", ctxErr: context.Canceled, coverage: leftover(true, "pf-x-0-0-1-0"), perr: context.Canceled, want: "-preflight: context canceled"},
		{name: "cancelled, no coverage", ctxErr: context.Canceled, perr: errors.New("writing coverage to x: denied (after: context canceled)"), want: "-preflight: writing coverage to x: denied (after: context canceled)"},
	} {
		warn, err := preflightVerdict(tc.ctxErr, tc.coverage, tc.perr)
		if warn != tc.warn {
			t.Errorf("%s: warning = %q, want %q", tc.name, warn, tc.warn)
		}
		if tc.want == "" {
			if err != nil {
				t.Errorf("%s: err = %v, want the run to go on", tc.name, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want %q", tc.name, err, tc.want)
		}
	}
}

// SL-6: runCmd refuses -create-width with -strategy (including -create-width 0)
// and outside steps mode, while accepting valid -mode steps invocations.
func TestRunCmdCreateWidthFlags(t *testing.T) {
	const digest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	dir := t.TempDir()
	manifest := filepath.Join(dir, "cmd.jsonl")
	row := `{"kind":"command","instance_id":"c1","image":"reg/cmd@` + digest + `","command":"true"}` + "\n"
	if err := os.WriteFile(manifest, []byte(row), 0o644); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name    string
		args    []string
		wantErr string
	}{
		{
			name:    "strategy with positive create-width",
			args:    []string{"-dataset", manifest, "-strategy", "none", "-create-width", "2", "-dry-run"},
			wantErr: "-create-width belongs to the step loop",
		},
		{
			name:    "strategy with zero create-width",
			args:    []string{"-dataset", manifest, "-strategy", "none", "-create-width", "0", "-dry-run"},
			wantErr: "-create-width belongs to the step loop",
		},
		{
			name:    "eval mode with create-width",
			args:    []string{"-dataset", manifest, "-mode", "eval", "-width", "4", "-create-width", "2", "-dry-run"},
			wantErr: "steps mode",
		},
		{
			name:    "valid steps mode dry-run",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "suspend", "-width", "4", "-create-width", "2", "-dry-run"},
			wantErr: "",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := runCmd(tc.args)
			switch {
			case tc.wantErr == "" && err != nil:
				t.Fatalf("runCmd(%v) = %v, want nil", tc.args, err)
			case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
				t.Fatalf("runCmd(%v) = %v, want error containing %q", tc.args, err, tc.wantErr)
			}
		})
	}
}

// SL-9: runCmd refuses -adopt with -strategy, outside steps mode, with a
// non-suspend park, on non-ate-env-api drivers before -dry-run, and when the
// runtime Backend lacks Adopter.
func TestRunCmdAdoptFlags(t *testing.T) {
	const digest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	dir := t.TempDir()
	manifest := filepath.Join(dir, "cmd.jsonl")
	row := `{"kind":"command","instance_id":"c1","image":"reg/cmd@` + digest + `","command":"true"}` + "\n"
	if err := os.WriteFile(manifest, []byte(row), 0o644); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name    string
		args    []string
		wantErr string
	}{
		{
			name:    "with strategy none",
			args:    []string{"-dataset", manifest, "-strategy", "none", "-adopt", "-dry-run"},
			wantErr: "-adopt belongs to the step loop",
		},
		{
			name:    "with strategy naive in steps mode",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-strategy", "naive", "-adopt", "-dry-run"},
			wantErr: "-adopt belongs to the step loop",
		},
		{
			name:    "agent-sandbox driver dry-run",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "suspend", "-adopt", "-backend", "agent-sandbox", "-access", "sdk", "-dry-run"},
			wantErr: "-adopt needs the ate-env API backend",
		},
		{
			name:    "substrate direct driver dry-run",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "suspend", "-adopt", "-backend", "substrate", "-access", "direct", "-dry-run"},
			wantErr: "-adopt needs the ate-env API backend",
		},
		{
			name:    "substrate sdk driver dry-run",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "suspend", "-adopt", "-backend", "substrate", "-access", "sdk", "-dry-run"},
			wantErr: "-adopt needs the ate-env API backend",
		},
		{
			name:    "delete park dry-run",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "delete", "-adopt", "-dry-run"},
			wantErr: "suspend",
		},
		{
			name:    "valid ate-env-api dry-run",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "suspend", "-adopt", "-dry-run"},
			wantErr: "",
		},
		{
			name:    "valid ate-env-api park-each dry-run",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "suspend", "-park-each", "-adopt", "-dry-run"},
			wantErr: "",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := runCmd(tc.args)
			switch {
			case tc.wantErr == "" && err != nil:
				t.Fatalf("runCmd(%v) = %v, want nil", tc.args, err)
			case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
				t.Fatalf("runCmd(%v) = %v, want error containing %q", tc.args, err, tc.wantErr)
			}
		})
	}

	// e2eFakeBackend does not implement swebench.Adopter, so a non-dry-run
	// invocation must fail before creating environments or writing a run event.
	testBackendOverride = e2eFakeBackend{}
	t.Cleanup(func() { testBackendOverride = nil })
	eventsOut := filepath.Join(dir, "adopt-non-adopter.jsonl")
	err := runCmd([]string{
		"-dataset", manifest,
		"-mode", "steps",
		"-park", "suspend",
		"-adopt",
		"-run-id", "adopt-check",
		"-out", eventsOut,
	})
	if err == nil || !strings.Contains(err.Error(), "Adopter") {
		t.Fatalf("runCmd with non-Adopter backend = %v, want Adopter error", err)
	}
}

// SL-14: runCmd refuses -wake-width with -strategy (including -wake-width 0),
// outside steps mode, and on non-suspend parks, while accepting valid -mode
// steps suspend invocations.
func TestRunCmdWakeWidthFlags(t *testing.T) {
	const digest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	dir := t.TempDir()
	manifest := filepath.Join(dir, "cmd.jsonl")
	row := `{"kind":"command","instance_id":"c1","image":"reg/cmd@` + digest + `","command":"true"}` + "\n"
	if err := os.WriteFile(manifest, []byte(row), 0o644); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name    string
		args    []string
		wantErr string
	}{
		{
			name:    "strategy with positive wake-width",
			args:    []string{"-dataset", manifest, "-strategy", "none", "-wake-width", "2", "-dry-run"},
			wantErr: "-wake-width belongs to the step loop",
		},
		{
			name:    "strategy with zero wake-width",
			args:    []string{"-dataset", manifest, "-strategy", "none", "-wake-width", "0", "-dry-run"},
			wantErr: "-wake-width belongs to the step loop",
		},
		{
			name:    "eval mode with wake-width",
			args:    []string{"-dataset", manifest, "-mode", "eval", "-width", "4", "-wake-width", "2", "-dry-run"},
			wantErr: "steps mode",
		},
		{
			name:    "delete park with wake-width",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "delete", "-width", "4", "-wake-width", "2", "-dry-run"},
			wantErr: "park mode suspend",
		},
		{
			name:    "negative wake-width",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "suspend", "-width", "4", "-wake-width", "-1", "-dry-run"},
			wantErr: ">= 0",
		},
		{
			name:    "wake-width above width",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "suspend", "-width", "4", "-wake-width", "5", "-dry-run"},
			wantErr: "must not exceed width",
		},
		{
			name:    "images-per-step with wake-width",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "delete", "-images-per-step", "1", "-width", "4", "-wake-width", "2", "-dry-run"},
			wantErr: "images per step",
		},
		{
			name:    "working-set prefetch with wake-width",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "suspend", "-prefetch", "-width", "4", "-wake-width", "2", "-dry-run"},
			wantErr: "step loop",
		},
		{
			name:    "valid steps suspend dry-run",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "suspend", "-width", "4", "-wake-width", "2", "-dry-run"},
			wantErr: "",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := runCmd(tc.args)
			switch {
			case tc.wantErr == "" && err != nil:
				t.Fatalf("runCmd(%v) = %v, want nil", tc.args, err)
			case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
				t.Fatalf("runCmd(%v) = %v, want error containing %q", tc.args, err, tc.wantErr)
			}
		})
	}
}

// TestSL39RunCmdSnapshotAfterSetupFlags checks SL-39 and SL-40: runCmd refuses
// -snapshot-after-setup with -strategy (including =false), on non-ate-env-api
// drivers, outside steps mode, with incompatible flags, on an empty-setup
// trajectory, with -label snapshot_after_setup=..., and on a non-Snapshotter
// backend, while accepting valid -dry-run invocations without dialing the API.
func TestSL39RunCmdSnapshotAfterSetupFlags(t *testing.T) {
	const digest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	dir := t.TempDir()
	manifest := filepath.Join(dir, "cmd.jsonl")
	row := `{"kind":"command","instance_id":"c1","image":"reg/cmd@` + digest + `","command":"true"}` + "\n"
	if err := os.WriteFile(manifest, []byte(row), 0o644); err != nil {
		t.Fatal(err)
	}
	schedPath := filepath.Join(dir, "schedule.json")
	schedJSON := `{"schema_version":"v1","scenario_name":"s1","jobs":[{"job":"j1","steps":[{"step":1,"tasks":[{"instance_id":"c1","image":"reg/cmd@` + digest + `"}]}]}]}` + "\n"
	if err := os.WriteFile(schedPath, []byte(schedJSON), 0o644); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name    string
		args    []string
		wantErr string
	}{
		{
			name:    "with strategy none",
			args:    []string{"-dataset", manifest, "-strategy", "none", "-snapshot-after-setup", "-dry-run"},
			wantErr: "-snapshot-after-setup belongs to the step loop",
		},
		{
			name:    "with strategy naive in steps mode",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-strategy", "naive", "-snapshot-after-setup", "-dry-run"},
			wantErr: "-snapshot-after-setup belongs to the step loop",
		},
		{
			name:    "with strategy none and explicit false",
			args:    []string{"-dataset", manifest, "-strategy", "none", "-snapshot-after-setup=false", "-dry-run"},
			wantErr: "-snapshot-after-setup belongs to the step loop",
		},
		{
			name:    "agent-sandbox driver dry-run",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "delete", "-snapshot-after-setup", "-backend", "agent-sandbox", "-access", "sdk", "-dry-run"},
			wantErr: "-snapshot-after-setup needs the ate-env API backend",
		},
		{
			name:    "substrate direct driver dry-run",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "delete", "-snapshot-after-setup", "-backend", "substrate", "-access", "direct", "-dry-run"},
			wantErr: "-snapshot-after-setup needs the ate-env API backend",
		},
		{
			name:    "substrate sdk driver dry-run",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "delete", "-snapshot-after-setup", "-backend", "substrate", "-access", "sdk", "-dry-run"},
			wantErr: "-snapshot-after-setup needs the ate-env API backend",
		},
		{
			name:    "eval mode",
			args:    []string{"-dataset", manifest, "-mode", "eval", "-snapshot-after-setup", "-dry-run"},
			wantErr: "steps mode",
		},
		{
			name:    "open-loop mode",
			args:    []string{"-dataset", manifest, "-mode", "open-loop", "-arrival-rate", "1", "-snapshot-after-setup", "-dry-run"},
			wantErr: "steps mode",
		},
		{
			name:    "park fork",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "fork", "-snapshot-after-setup", "-dry-run"},
			wantErr: "park mode fork",
		},
		{
			name:    "with adopt",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "suspend", "-adopt", "-snapshot-after-setup", "-dry-run"},
			wantErr: "cannot be combined with adopt",
		},
		{
			name:    "with images-per-step",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "delete", "-images-per-step", "1", "-snapshot-after-setup", "-dry-run"},
			wantErr: "images per step",
		},
		{
			name:    "with schedule",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "delete", "-schedule", schedPath, "-snapshot-after-setup", "-dry-run"},
			wantErr: "working-set flags",
		},
		{
			name:    "with group-size",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "delete", "-group-size", "2", "-snapshot-after-setup", "-dry-run"},
			wantErr: "working-set flags",
		},
		{
			name:    "with prefetch",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "suspend", "-prefetch", "-snapshot-after-setup", "-dry-run"},
			wantErr: "working-set flags",
		},
		{
			name:    "with tasks-per-step",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "delete", "-tasks-per-step", "1", "-snapshot-after-setup", "-dry-run"},
			wantErr: "working-set flags",
		},
		{
			name:    "with step-pause",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "suspend", "-step-pause", "1s", "-snapshot-after-setup", "-dry-run"},
			wantErr: "working-set flags",
		},
		{
			name:    "empty setup trajectory",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "delete", "-trajectory", "workload-file-read-one", "-snapshot-after-setup", "-dry-run"},
			wantErr: "at least one setup step",
		},
		{
			name:    "reserved label",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "delete", "-label", "snapshot_after_setup=true", "-dry-run"},
			wantErr: "snapshot_after_setup",
		},
		{
			name:    "valid default driver dry-run",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "suspend", "-snapshot-after-setup", "-dry-run"},
			wantErr: "",
		},
		{
			name:    "valid explicit ate-env-api dry-run",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "delete", "-backend", "substrate", "-access", "ate-env-api", "-snapshot-after-setup", "-dry-run"},
			wantErr: "",
		},
		{
			name:    "valid park delete park-each dry-run",
			args:    []string{"-dataset", manifest, "-mode", "steps", "-park", "delete", "-park-each", "-rollouts", "3", "-snapshot-after-setup", "-dry-run"},
			wantErr: "",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := runCmd(tc.args)
			switch {
			case tc.wantErr == "" && err != nil:
				t.Fatalf("runCmd(%v) = %v, want nil", tc.args, err)
			case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
				t.Fatalf("runCmd(%v) = %v, want error containing %q", tc.args, err, tc.wantErr)
			}
		})
	}

	// e2eFakeBackend does not implement swebench.Snapshotter, so a non-dry-run
	// invocation must fail before creating environments or writing a run event.
	testBackendOverride = e2eFakeBackend{}
	t.Cleanup(func() { testBackendOverride = nil })
	eventsOut := filepath.Join(dir, "snap-non-snapshotter.jsonl")
	err := runCmd([]string{
		"-dataset", manifest,
		"-mode", "steps",
		"-park", "delete",
		"-snapshot-after-setup",
		"-run-id", "snap-check",
		"-out", eventsOut,
	})
	if err == nil || !strings.Contains(err.Error(), "Snapshotter") {
		t.Fatalf("runCmd with non-Snapshotter backend = %v, want Snapshotter error", err)
	}
	if data, rerr := os.ReadFile(eventsOut); rerr == nil && len(bytes.TrimSpace(data)) > 0 {
		t.Fatalf("unexpected events written on refused run: %s", data)
	}

	t.Run("checks snapshots before truncating out or running preflight", func(t *testing.T) {
		testBackendOverride = nil
		t.Setenv("SUBSTRATE_ENV_AUTH_TOKEN", "")
		api := &noSnapshotPreflightAPI{}
		srv := grpc.NewServer()
		ateenvv1alpha.RegisterEnvironmentServiceServer(srv, api)
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("net.Listen: %v", err)
		}
		go func() { _ = srv.Serve(lis) }()
		t.Cleanup(srv.Stop)

		pfDir := t.TempDir()
		plan := schema.ImagePlacement{
			SchemaVersion: schema.SchemaVersion,
			UnpackFactor:  1,
			Replication:   1,
			Domains: []schema.PlacementDomain{
				{Name: "d0", Selector: map[string]string{"ate-env/domain": "d0"}, Nodes: 1},
			},
			Images: []schema.ImagePlacementEntry{
				{Image: "reg/cmd@" + digest, Domains: []string{"d0"}},
			},
		}
		planBytes, err := json.Marshal(plan)
		if err != nil {
			t.Fatal(err)
		}
		planPath := filepath.Join(pfDir, "image-placement.json")
		if err := os.WriteFile(planPath, planBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		outPath := filepath.Join(pfDir, "events.jsonl")
		const prior = "keep-me\n"
		if err := os.WriteFile(outPath, []byte(prior), 0o644); err != nil {
			t.Fatal(err)
		}

		err = runCmd([]string{
			"-endpoint", lis.Addr().String(),
			"-dataset", manifest,
			"-mode", "steps",
			"-park", "delete",
			"-snapshot-after-setup",
			"-placement", planPath,
			"-preflight",
			"-run-id", "snap-pf",
			"-out", outPath,
		})
		if err == nil || !strings.Contains(err.Error(), "does not serve snapshots") {
			t.Fatalf("runCmd = %v, want error naming missing snapshots feature", err)
		}
		api.mu.Lock()
		infoCalls, ensureCalls, warmCalls := api.infoCalls, api.ensureCalls, api.warmCalls
		api.mu.Unlock()
		if infoCalls != 1 || ensureCalls != 0 || warmCalls != 0 {
			t.Errorf("calls: info=%d ensure=%d warm=%d, want 1/0/0", infoCalls, ensureCalls, warmCalls)
		}
		got, err := os.ReadFile(outPath)
		if err != nil {
			t.Fatalf("read %s: %v", outPath, err)
		}
		if string(got) != prior {
			t.Errorf("-out content = %q, want untouched %q", got, prior)
		}
		for _, name := range []string{"preflight-events.jsonl", "preflight-coverage.json"} {
			if _, err := os.Stat(filepath.Join(pfDir, name)); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("%s stat err = %v, want not exist", name, err)
			}
		}
	})
}

type noSnapshotPreflightAPI struct {
	ateenvv1alpha.UnimplementedEnvironmentServiceServer
	mu          sync.Mutex
	infoCalls   int
	ensureCalls int
	warmCalls   int
}

func (a *noSnapshotPreflightAPI) GetServerInfo(context.Context, *ateenvv1alpha.GetServerInfoRequest) (*ateenvv1alpha.GetServerInfoResponse, error) {
	a.mu.Lock()
	a.infoCalls++
	a.mu.Unlock()
	return &ateenvv1alpha.GetServerInfoResponse{
		Server:   "ate-env-api",
		Version:  "test",
		Features: []string{"rootfs_image"},
	}, nil
}

func (a *noSnapshotPreflightAPI) EnsureImageTemplate(context.Context, *ateenvv1alpha.EnsureImageTemplateRequest) (*ateenvv1alpha.ImageStatus, error) {
	a.mu.Lock()
	a.ensureCalls++
	a.mu.Unlock()
	return &ateenvv1alpha.ImageStatus{}, nil
}

func (a *noSnapshotPreflightAPI) WarmImage(*ateenvv1alpha.WarmImageRequest, grpc.ServerStreamingServer[ateenvv1alpha.WarmImageEvent]) error {
	a.mu.Lock()
	a.warmCalls++
	a.mu.Unlock()
	return nil
}

// TestSL22LoadScheduleTrajectories checks SL-22: loading sibling trajectories,
// failing when trajectories/ exists and a named file is missing, unreadable,
// or name-mismatched, rejecting path traversal even without trajectories/, and
// logging one warning when falling back without trajectories/.
func TestSL22LoadScheduleTrajectories(t *testing.T) {
	dir := t.TempDir()
	trajDir := filepath.Join(dir, "trajectories")
	if err := os.MkdirAll(trajDir, 0o755); err != nil {
		t.Fatal(err)
	}
	yamlA := "name: traj_a\nsteps:\n  - name: s1\n    run: echo a\n"
	if err := os.WriteFile(filepath.Join(trajDir, "traj_a.yaml"), []byte(yamlA), 0o644); err != nil {
		t.Fatal(err)
	}
	schedPath := filepath.Join(dir, "schedule.json")

	// Valid load (with padded name trimmed).
	schedOK := &schema.Schedule{
		Jobs: []schema.ScheduledJob{{
			Job: "job1",
			Steps: []schema.ScheduledStep{{
				Step: 1,
				Tasks: []schema.ScheduledTask{
					{InstanceID: "inst-a", Image: "img:a", Trajectory: " traj_a "},
					{InstanceID: "inst-c", Image: "img:c"},
				},
			}},
		}},
	}
	got, err := loadScheduleTrajectories(schedPath, schedOK, map[string]string{"K": "V"}, nil)
	if err != nil {
		t.Fatalf("loadScheduleTrajectories() error = %v", err)
	}
	if len(got) != 1 || got["traj_a"] == nil {
		t.Fatalf("got = %v, want only traj_a", got)
	}
	if got["traj_a"].Vars["K"] != "V" {
		t.Fatalf("Vars[K] = %q, want V", got["traj_a"].Vars["K"])
	}

	// Missing file when trajectories/ exists must fail loudly.
	schedMissing := &schema.Schedule{
		Jobs: []schema.ScheduledJob{{
			Job: "job1",
			Steps: []schema.ScheduledStep{{
				Step: 1,
				Tasks: []schema.ScheduledTask{
					{InstanceID: "inst-a", Image: "img:a", Trajectory: "traj_a"},
					{InstanceID: "inst-b", Image: "img:b", Trajectory: "missing_traj"},
				},
			}},
		}},
	}
	if _, err := loadScheduleTrajectories(schedPath, schedMissing, nil, nil); err == nil || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing sibling file err = %v, want os.ErrNotExist", err)
	}

	// Mismatched YAML name field must fail loudly.
	yamlBadName := "name: other_name\nsteps:\n  - name: s1\n    run: echo other\n"
	if err := os.WriteFile(filepath.Join(trajDir, "mismatch.yaml"), []byte(yamlBadName), 0o644); err != nil {
		t.Fatal(err)
	}
	schedMismatch := &schema.Schedule{
		Jobs: []schema.ScheduledJob{{
			Job: "job1",
			Steps: []schema.ScheduledStep{{
				Step:  1,
				Tasks: []schema.ScheduledTask{{InstanceID: "inst-m", Image: "img:m", Trajectory: "mismatch"}},
			}},
		}},
	}
	if _, err := loadScheduleTrajectories(schedPath, schedMismatch, nil, nil); err == nil || !strings.Contains(err.Error(), `has name "other_name", want "mismatch"`) {
		t.Fatalf("mismatched name err = %v, want name mismatch error", err)
	}

	// Unreadable file must preserve permission denied (not "no file or built-in trajectory").
	if os.Geteuid() != 0 {
		noReadPath := filepath.Join(trajDir, "secret.yaml")
		if err := os.WriteFile(noReadPath, []byte("name: secret\nsteps:\n  - name: s1\n    run: echo s\n"), 0o000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(noReadPath, 0o644) })
		schedNoRead := &schema.Schedule{
			Jobs: []schema.ScheduledJob{{
				Job: "job1",
				Steps: []schema.ScheduledStep{{
					Step:  1,
					Tasks: []schema.ScheduledTask{{InstanceID: "inst-s", Image: "img:s", Trajectory: "secret"}},
				}},
			}},
		}
		if _, err := loadScheduleTrajectories(schedPath, schedNoRead, nil, nil); err == nil || !strings.Contains(strings.ToLower(err.Error()), "permission denied") {
			t.Fatalf("unreadable file err = %v, want permission denied", err)
		}
	}

	// Reject path traversal even when trajectories/ directory does NOT exist.
	noDir := t.TempDir()
	noDirSchedPath := filepath.Join(noDir, "schedule.json")
	badSched := &schema.Schedule{
		Jobs: []schema.ScheduledJob{{
			Job: "job1",
			Steps: []schema.ScheduledStep{{
				Step:  1,
				Tasks: []schema.ScheduledTask{{InstanceID: "inst-x", Image: "img:x", Trajectory: "../escape"}},
			}},
		}},
	}
	if _, err := loadScheduleTrajectories(noDirSchedPath, badSched, nil, nil); err == nil || !strings.Contains(err.Error(), "invalid path") {
		t.Fatalf("bad trajectory name without trajectories/ dir err = %v, want invalid path error", err)
	}

	// Missing trajectories/ directory logs one warning and returns nil.
	var warnBuf bytes.Buffer
	warnLog := slog.New(slog.NewJSONHandler(&warnBuf, nil))
	resolveSched := &schema.Schedule{
		Jobs: []schema.ScheduledJob{{
			Job: "job1",
			Steps: []schema.ScheduledStep{{
				Step: 1,
				Tasks: []schema.ScheduledTask{
					{InstanceID: "inst-1", Image: "img:1", Trajectory: "swebench-gold"},
					{InstanceID: "inst-2", Image: "img:2", Trajectory: "swebench-gold"},
				},
			}},
		}},
	}
	gotNil, err := loadScheduleTrajectories(noDirSchedPath, resolveSched, nil, warnLog)
	if err != nil {
		t.Fatalf("missing trajectories/ dir err = %v, want nil", err)
	}
	if gotNil != nil {
		t.Fatalf("missing trajectories/ dir map = %v, want nil", gotNil)
	}
	if !strings.Contains(warnBuf.String(), "swebench-gold") || !strings.Contains(warnBuf.String(), `"tasks":2`) {
		t.Fatalf("expected warning with tasks=2 and first_trajectory=swebench-gold, got:\n%s", warnBuf.String())
	}
}

type recordingRunBackend struct {
	mu   sync.Mutex
	runs []string
}

func (b *recordingRunBackend) Create(_ context.Context, _, _ string) (swebench.Sandbox, error) {
	return &recordingRunSandbox{b: b}, nil
}
func (b *recordingRunBackend) Delete(_ context.Context, _ string) error { return nil }

type recordingRunSandbox struct {
	b *recordingRunBackend
}

func (s *recordingRunSandbox) Run(_ context.Context, command string, _ time.Duration) (swebench.Result, error) {
	s.b.mu.Lock()
	s.b.runs = append(s.b.runs, command)
	s.b.mu.Unlock()
	return swebench.Result{ExitCode: 0, Stdout: "ok\n"}, nil
}
func (s *recordingRunSandbox) WriteFile(_ context.Context, _ string, _ []byte, _ fs.FileMode) error {
	return nil
}
func (s *recordingRunSandbox) Suspend(_ context.Context) error { return nil }
func (s *recordingRunSandbox) Delete(_ context.Context) error  { return nil }

// TestSL21RunCmdConvertTracePerTaskReplay checks SL-21 end-to-end through the
// CLI: convert-trace writes schedule.json + trajectories/*.yaml, and runCmd
// with -schedule replays each task's own commands.
func TestSL21RunCmdConvertTracePerTaskReplay(t *testing.T) {
	const digestA = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	const digestB = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	dir := t.TempDir()
	tracePath := filepath.Join(dir, "trace.jsonl")
	outDir := filepath.Join(dir, "converted")
	t0 := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	exitZero := 0
	rawEvents := []schema.TraceEvent{
		{SchemaVersion: schema.SchemaVersion, TS: t0, Job: "j", Step: 1, Env: "env-a", Image: "reg/img-a@" + digestA, Op: "create", DurMS: 10, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: t0.Add(time.Second), Job: "j", Step: 1, Env: "env-a", Op: "exec", Command: []string{"sh", "-c", "echo task-a-cmd"}, DurMS: 5, Exit: &exitZero, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: t0.Add(2 * time.Second), Job: "j", Step: 1, Env: "env-b", Image: "reg/img-b@" + digestB, Op: "create", DurMS: 10, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: t0.Add(3 * time.Second), Job: "j", Step: 1, Env: "env-b", Op: "exec", Command: []string{"sh", "-c", "echo task-b-cmd"}, DurMS: 5, Exit: &exitZero, OK: true},
	}
	var traceBuf bytes.Buffer
	enc := json.NewEncoder(&traceBuf)
	for _, ev := range rawEvents {
		if err := enc.Encode(ev); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(tracePath, traceBuf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := convertTraceCmd([]string{"-in", tracePath, "-out", outDir, "-job", "j"}); err != nil {
		t.Fatalf("convertTraceCmd: %v", err)
	}

	rb := &recordingRunBackend{}
	testBackendOverride = rb
	t.Cleanup(func() { testBackendOverride = nil })

	eventsPath := filepath.Join(dir, "events.jsonl")
	err := runCmd([]string{
		"-dataset", filepath.Join(outDir, "instances.jsonl"),
		"-mode", "steps",
		"-schedule", filepath.Join(outDir, "schedule.json"),
		"-trajectory", filepath.Join(outDir, "trajectory.yaml"),
		"-width", "2",
		"-run-id", "sl21-e2e",
		"-out", eventsPath,
	})
	if err != nil {
		t.Fatalf("runCmd: %v", err)
	}
	counts := map[string]int{}
	for _, cmd := range rb.runs {
		counts[cmd]++
	}
	if counts["echo task-a-cmd"] != 1 || counts["echo task-b-cmd"] != 1 {
		t.Fatalf("expected task-a-cmd and task-b-cmd once each, got %v", counts)
	}
	raw, err := os.ReadFile(eventsPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"schedule_trajectories":"2"`) {
		t.Fatalf("run event missing schedule_trajectories=2:\n%s", raw)
	}
}

// TestSL23RunCmdScheduleTrajectorySetAndDryRun checks SL-23: -set keys read
// only by per-task trajectories are accepted, and broken templates in per-task
// trajectories fail -dry-run.
func TestSL23RunCmdScheduleTrajectorySetAndDryRun(t *testing.T) {
	const digest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	dir := t.TempDir()
	manifest := filepath.Join(dir, "instances.jsonl")
	if err := os.WriteFile(manifest, []byte(`{"kind":"command","instance_id":"inst-a","image":"reg/a@`+digest+`","command":"true"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	globalTraj := filepath.Join(dir, "global.yaml")
	if err := os.WriteFile(globalTraj, []byte("name: global\nsteps:\n  - name: s1\n    run: echo global\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	trajDir := filepath.Join(dir, "trajectories")
	if err := os.MkdirAll(trajDir, 0o755); err != nil {
		t.Fatal(err)
	}
	sched := schema.Schedule{
		SchemaVersion: schema.SchemaVersion,
		ScenarioName:  "sl23",
		Jobs: []schema.ScheduledJob{{
			Job:        "j",
			ParkPolicy: schema.ParkDelete,
			Steps: []schema.ScheduledStep{{
				Step: 1,
				Tasks: []schema.ScheduledTask{{
					InstanceID: "inst-a",
					Image:      "reg/a@" + digest,
					Trajectory: "task-a",
				}},
			}},
		}},
	}
	schedBytes, err := json.Marshal(sched)
	if err != nil {
		t.Fatal(err)
	}
	schedPath := filepath.Join(dir, "schedule.json")
	if err := os.WriteFile(schedPath, schedBytes, 0o644); err != nil {
		t.Fatal(err)
	}

	// 1. -set WHO=me used only by sibling trajectories/task-a.yaml succeeds in -dry-run.
	goodPerTask := "name: task-a\nsteps:\n  - name: s1\n    run: echo {{var \"WHO\" \"dflt\"}}\n"
	if err := os.WriteFile(filepath.Join(trajDir, "task-a.yaml"), []byte(goodPerTask), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := runCmd([]string{
		"-dataset", manifest,
		"-mode", "steps",
		"-schedule", schedPath,
		"-trajectory", globalTraj,
		"-set", "WHO=me",
		"-dry-run",
	}); err != nil {
		t.Fatalf("-set WHO=me on sibling trajectory failed -dry-run: %v", err)
	}

	// 2. Broken template {{.NoSuchField}} in sibling trajectories/task-a.yaml fails -dry-run.
	badPerTask := "name: task-a\nsteps:\n  - name: s1\n    run: echo {{.NoSuchField}}\n"
	if err := os.WriteFile(filepath.Join(trajDir, "task-a.yaml"), []byte(badPerTask), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := runCmd([]string{
		"-dataset", manifest,
		"-mode", "steps",
		"-schedule", schedPath,
		"-trajectory", globalTraj,
		"-dry-run",
	}); err == nil || !strings.Contains(err.Error(), "NoSuchField") {
		t.Fatalf("broken sibling template in -dry-run err = %v, want error naming NoSuchField", err)
	}
}

func TestResolveTraceInputPaths(t *testing.T) {
	dir := t.TempDir()
	a := filepath.Join(dir, "a.jsonl")
	b := filepath.Join(dir, "b.jsonl")
	withComma := filepath.Join(dir, "with,comma.jsonl")
	withBracket := filepath.Join(dir, "with[1].jsonl")
	ignored := filepath.Join(dir, "notes.txt")
	for _, p := range []string{a, b, withComma, withBracket, ignored} {
		if err := os.WriteFile(p, []byte("{}\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	// Subdirectories and symlinks to directories (even ending in .jsonl) must be skipped.
	subDir := filepath.Join(dir, "nested")
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(subDir, filepath.Join(dir, "dirlink.jsonl")); err != nil {
		t.Fatal(err)
	}
	gotDir, err := resolveTraceInputPaths([]string{dir})
	if err != nil {
		t.Fatalf("resolve dir: %v", err)
	}
	wantAll := []string{a, b, withComma, withBracket}
	sort.Strings(wantAll)
	if !reflect.DeepEqual(gotDir, wantAll) {
		t.Fatalf("resolve dir = %v, want %v", gotDir, wantAll)
	}
	// Literal paths with commas or brackets work directly.
	gotLit, err := resolveTraceInputPaths([]string{withComma, withBracket})
	if err != nil {
		t.Fatalf("resolve literal comma/bracket paths: %v", err)
	}
	if !reflect.DeepEqual(gotLit, []string{withComma, withBracket}) {
		t.Fatalf("resolve literal = %v, want [%s %s]", gotLit, withComma, withBracket)
	}
	// Dedup normalizes paths (dir//a.jsonl == dir/a.jsonl).
	gotDedup, err := resolveTraceInputPaths([]string{a, dir + "//a.jsonl"})
	if err != nil {
		t.Fatalf("resolve dedup: %v", err)
	}
	if !reflect.DeepEqual(gotDedup, []string{a}) {
		t.Fatalf("resolve dedup = %v, want [%s]", gotDedup, a)
	}
	gotGlob, err := resolveTraceInputPaths([]string{filepath.Join(dir, "?.jsonl")})
	if err != nil {
		t.Fatalf("resolve glob: %v", err)
	}
	if !reflect.DeepEqual(gotGlob, []string{a, b}) {
		t.Fatalf("resolve glob = %v, want [%s %s]", gotGlob, a, b)
	}
	// Glob matching directories + files skips directories and symlinks to directories.
	gotStar, err := resolveTraceInputPaths([]string{filepath.Join(dir, "*.jsonl")})
	if err != nil {
		t.Fatalf("resolve *.jsonl glob with dir symlink: %v", err)
	}
	if !reflect.DeepEqual(gotStar, wantAll) {
		t.Fatalf("resolve *.jsonl glob = %v, want %v", gotStar, wantAll)
	}
}

// TestConvertTraceAndRunCLIFlags checks SL-26 (run -dry-run with read steps
// passes on default substrate and -access direct, while -backend agent-sandbox
// refuses with "require -backend substrate"), repeatable -in shard flags,
// -safe-replay-writes / -pace-start-to-start flag forwarding, and the compound
// /r2e_tests warning naming trajectory and step.
// SL-26, SL-49: validates -portable-replay, -read-file, and -safe-replay-writes CLI forwarding.
func TestConvertTraceAndRunCLIFlags(t *testing.T) {
	dir := t.TempDir()
	t0 := time.Date(2026, 10, 22, 12, 0, 0, 0, time.UTC)
	exitZero := 0
	ms := func(d int) time.Time { return t0.Add(time.Duration(d) * time.Millisecond) }

	writeTrace := func(name string, evs []schema.TraceEvent) string {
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
	trPath := writeTrace("trace,1[a].jsonl", []schema.TraceEvent{
		{SchemaVersion: schema.SchemaVersion, TS: ms(5), Job: "j", Step: 1, Env: "e1", Op: "write_file", Path: "/testbed/x.py", Bytes: 16, DurMS: 5, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(35), Job: "j", Step: 1, Env: "e1", Op: "read_file", Path: "/testbed/x.py", Bytes: 16, DurMS: 5, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(75), Job: "j", Step: 1, Env: "e1", Op: "exec", Command: []string{"bash", "-c", "tar czf /tmp/r2e_tests.tar.gz /r2e_tests && bash run_tests.sh"}, DurMS: 10, Exit: &exitZero, OK: true},
	})

	// 1. convert-trace with -safe-replay-writes and -pace-start-to-start, verifying stderr names trajectory and step for kept compound command.
	out1 := filepath.Join(dir, "out1")
	origStderr := os.Stderr
	rPipe, wPipe, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stderr = wPipe
	convErr := convertTraceCmd([]string{"-in", trPath, "-out", out1, "-safe-replay-writes", "-pace-start-to-start"})
	_ = wPipe.Close()
	os.Stderr = origStderr
	var stderrBuf bytes.Buffer
	_, _ = stderrBuf.ReadFrom(rPipe)
	_ = rPipe.Close()
	if convErr != nil {
		t.Fatalf("convertTraceCmd: %v", convErr)
	}
	if !strings.Contains(stderrBuf.String(), "j-s1-e1:step-3-run") {
		t.Fatalf("stderr warning should name trajectory and step (j-s1-e1:step-3-run), got:\n%s", stderrBuf.String())
	}
	loaded, err := swebench.LoadTrajectory(filepath.Join(out1, "trajectory.yaml"))
	if err != nil {
		t.Fatalf("LoadTrajectory: %v", err)
	}
	if !loaded.PaceStartToStart {
		t.Fatal("expected PaceStartToStart=true from -pace-start-to-start flag")
	}
	if loaded.Steps[0].Write == nil || !strings.HasPrefix(loaded.Steps[0].Write.Path, "/tmp/replay-write-") {
		t.Fatalf("expected redirected write path from -safe-replay-writes, got %+v", loaded.Steps[0].Write)
	}

	// 2. Repeatable -in flags: passing two -in flags keeps both shards (not just the last).
	trPath2 := writeTrace("shard2.jsonl", []schema.TraceEvent{
		{SchemaVersion: schema.SchemaVersion, TS: ms(20), Job: "j", Step: 1, Env: "e2", Op: "exec", Command: []string{"sh", "-c", "echo two"}, DurMS: 5, Exit: &exitZero, OK: true},
	})
	outMulti := filepath.Join(dir, "out-multi")
	if err := convertTraceCmd([]string{"-in", trPath, "-in", trPath2, "-out", outMulti}); err != nil {
		t.Fatalf("convertTraceCmd two -in flags: %v", err)
	}
	multiInsts, err := swebench.LoadDataset(filepath.Join(outMulti, "instances.jsonl"))
	if err != nil {
		t.Fatalf("LoadDataset(out-multi): %v", err)
	}
	if len(multiInsts) != 2 {
		t.Fatalf("two -in flags produced %d instances, want 2 (both shards kept)", len(multiInsts))
	}

	// 3. run -convert-trace accepts -safe-replay-writes and -pace-start-to-start.
	out2 := filepath.Join(dir, "out2")
	if err := runCmd([]string{"-convert-trace", trPath, "-trace-out", out2, "-safe-replay-writes", "-pace-start-to-start"}); err != nil {
		t.Fatalf("runCmd -convert-trace with new flags: %v", err)
	}
	loaded2, err := swebench.LoadTrajectory(filepath.Join(out2, "trajectory.yaml"))
	if err != nil {
		t.Fatalf("LoadTrajectory(out2): %v", err)
	}
	if !loaded2.PaceStartToStart || !strings.HasPrefix(loaded2.Steps[0].Write.Path, "/tmp/replay-write-") {
		t.Fatalf("runCmd -convert-trace did not forward flags: pace=%v write=%+v", loaded2.PaceStartToStart, loaded2.Steps[0].Write)
	}

	// 3b. convert-trace and run -convert-trace forward -portable-replay.
	out3 := filepath.Join(dir, "out3")
	if err := convertTraceCmd([]string{"-in", trPath, "-out", out3, "-portable-replay"}); err != nil {
		t.Fatalf("convertTraceCmd -portable-replay: %v", err)
	}
	loaded3, err := swebench.LoadTrajectory(filepath.Join(out3, "trajectory.yaml"))
	if err != nil {
		t.Fatalf("LoadTrajectory(out3): %v", err)
	}
	if !strings.Contains(loaded3.Steps[2].Run, "portable-replay:") {
		t.Fatalf("convert-trace -portable-replay did not normalize run_tests.sh: %q", loaded3.Steps[2].Run)
	}
	out4 := filepath.Join(dir, "out4")
	if err := runCmd([]string{"-convert-trace", trPath, "-trace-out", out4, "-portable-replay"}); err != nil {
		t.Fatalf("runCmd -convert-trace -portable-replay: %v", err)
	}
	loaded4, err := swebench.LoadTrajectory(filepath.Join(out4, "trajectory.yaml"))
	if err != nil {
		t.Fatalf("LoadTrajectory(out4): %v", err)
	}
	if !strings.Contains(loaded4.Steps[2].Run, "portable-replay:") {
		t.Fatalf("run -convert-trace -portable-replay did not normalize run_tests.sh: %q", loaded4.Steps[2].Run)
	}

	// 4. run -dry-run with a read step and the default (substrate) backend MUST PASS (SL-26).
	if err := runCmd([]string{
		"-dataset", filepath.Join(out1, "instances.jsonl"),
		"-trajectory", filepath.Join(out1, "trajectory.yaml"),
		"-dry-run",
	}); err != nil {
		t.Fatalf("runCmd -dry-run (default substrate backend) with read step = %v, want nil", err)
	}
	if err := runCmd([]string{
		"-dataset", filepath.Join(out1, "instances.jsonl"),
		"-trajectory", filepath.Join(out1, "trajectory.yaml"),
		"-access", "direct",
		"-dry-run",
	}); err != nil {
		t.Fatalf("runCmd -dry-run (-access direct) with read step = %v, want nil", err)
	}

	// 5. run -backend agent-sandbox -dry-run refuses a trajectory with read steps (SL-26).
	err = runCmd([]string{
		"-dataset", filepath.Join(out1, "instances.jsonl"),
		"-trajectory", filepath.Join(out1, "trajectory.yaml"),
		"-backend", "agent-sandbox",
		"-dry-run",
	})
	if err == nil || !strings.Contains(err.Error(), "require -backend substrate") {
		t.Fatalf("runCmd -backend agent-sandbox with read step err = %v, want error containing %q", err, "require -backend substrate")
	}

	// 6. run -schedule with per-task read step in trajectories/ is also refused on -backend agent-sandbox.
	plainTraj := filepath.Join(dir, "plain.yaml")
	if err := os.WriteFile(plainTraj, []byte("name: plain\nsteps:\n  - name: s1\n    run: \"true\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	err = runCmd([]string{
		"-dataset", filepath.Join(out1, "instances.jsonl"),
		"-mode", "steps",
		"-schedule", filepath.Join(out1, "schedule.json"),
		"-trajectory", plainTraj,
		"-backend", "agent-sandbox",
		"-dry-run",
	})
	if err == nil || !strings.Contains(err.Error(), "require -backend substrate") {
		t.Fatalf("runCmd -schedule -backend agent-sandbox with per-task read step err = %v, want error containing %q", err, "require -backend substrate")
	}
}
