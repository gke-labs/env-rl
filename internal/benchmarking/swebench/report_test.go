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
	"errors"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/benchmarking/schema"
)

func TestPercentile(t *testing.T) {
	s := []float64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	if p := percentile(s, 0.5); p != 5 {
		t.Errorf("p50 = %v", p)
	}
	if p := percentile(s, 0.95); p != 10 {
		t.Errorf("p95 = %v", p)
	}
	if p := percentile(s, 1); p != 10 {
		t.Errorf("max = %v", p)
	}
	if p := percentile(nil, 0.5); p != 0 {
		t.Errorf("empty = %v", p)
	}
	thirteen := make([]float64, 13)
	for i := range thirteen {
		thirteen[i] = float64(i + 1)
	}
	if p := percentile(thirteen, 0.95); p != 13 {
		t.Errorf("nearest rank p95 of 13 samples = %v, want the 13th", p)
	}
}

func TestSummarizeRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	rec := NewRecorder(&buf)
	rec.Record(Event{RunID: "r", Event: EventCreate, Env: "e1", DurMS: 100, OK: true})
	rec.Record(Event{RunID: "r", Event: EventCreate, Env: "e2", DurMS: 300, OK: false, Err: "boom"})
	rec.Record(Event{RunID: "r", Event: EventStep, Name: "run_tests", DurMS: 50, OK: true, Exit: intp(0)})
	rec.Record(Event{RunID: "r", Event: EventStep, Name: "explore", DurMS: 5, OK: true, Exit: intp(0)})
	rec.Record(Event{RunID: "r", Event: EventTask, Step: 1, DurMS: 500, OK: true, Reward: intp(1)})
	rec.Record(Event{RunID: "r", Event: EventTask, Step: 1, DurMS: 600, OK: false})
	rec.Record(Event{RunID: "r", Event: EventWake, Step: 2, DurMS: 40, OK: true, Attempts: 3})
	rec.Record(Event{RunID: "r", Event: EventStep, Name: "grade", Instance: "repo__x-1", DurMS: 9, OK: true, Reward: intp(0),
		Detail: "f2p 1/1 p2p 3/4"})
	rec.Record(Event{RunID: "r", Event: EventStep, Name: "grade", Instance: "repo__x-2", DurMS: 9, OK: true, Reward: intp(0), Tail: "no json"})
	rec.Record(Event{RunID: "r", Event: EventStep, Name: "grade", Instance: "repo__x-3", DurMS: 9, OK: true, Reward: intp(0),
		Tail: `{"valid": true, "resolved": false, "f2p": "0/1", "p2p": "2/2"}`})
	rec.Record(Event{RunID: "r", Event: EventStep, Name: "grade", Instance: "repo__x-1", DurMS: 9, OK: true, Reward: intp(0),
		Tail: `{"valid": false, "resolved": false}`})
	rec.Record(Event{RunID: "r", Event: EventTask, Step: 2, DurMS: 700, OK: true, Reward: intp(0)})
	rec.Record(Event{RunID: "r", Event: EventBarrier, Step: 1, DurMS: 650, OK: true, Count: 2})
	rec.Record(Event{RunID: "r", Event: EventPark, Name: "suspend", Step: 1, DurMS: 90, OK: true, Count: 1})
	rec.Record(Event{RunID: "r", Event: EventRun, Name: "steps", DurMS: 2000, OK: false, Count: 3})
	if err := rec.Close(); err != nil {
		t.Fatal(err)
	}
	if rec.Len() != 15 {
		t.Fatalf("recorded %d", rec.Len())
	}

	rep, err := Summarize(strings.NewReader(buf.String()))
	if err != nil {
		t.Fatal(err)
	}
	if rep.RunID != "r" || rep.Mode != "steps" || rep.RunMS != 2000 {
		t.Fatalf("header: %+v", rep)
	}
	if rep.Tasks != 3 || rep.Failed != 1 || rep.Rewarded != 1 {
		t.Fatalf("tasks: %+v", rep)
	}
	find := func(event, name string) Stat {
		for _, s := range rep.Stats {
			if s.Event == event && s.Name == name {
				return s
			}
		}
		t.Fatalf("no stat %s/%s in %+v", event, name, rep.Stats)
		return Stat{}
	}
	if c := find(EventCreate, ""); c.Count != 2 || c.Failed != 1 || c.P50MS != 100 || c.MaxMS != 100 {
		t.Fatalf("create: %+v", c)
	}
	if s := find(EventStep, "run_tests"); s.Count != 1 || s.P50MS != 50 {
		t.Fatalf("step: %+v", s)
	}
	if len(rep.Steps) != 2 || rep.Steps[0].BarrierMS != 650 || rep.Steps[0].ParkMS != 90 || rep.Steps[0].Live != 2 || rep.Steps[1].WakeP50MS != 40 {
		t.Fatalf("steps: %+v", rep.Steps)
	}
	if len(rep.Errors) != 1 || rep.Errors[0].Err != "boom" || rep.Errors[0].Count != 1 {
		t.Fatalf("errors: %+v", rep.Errors)
	}
	if w := find(EventWake, ""); w.Retried != 1 {
		t.Fatalf("wake retried: %+v", w)
	}
	if len(rep.Unresolved) != 3 || rep.Unresolved[0].Instance != "repo__x-1" || rep.Unresolved[0].Reason != "f2p 1/1 p2p 3/4" ||
		rep.Unresolved[1].Reason != "reward 0" || rep.Unresolved[2].Reason != "f2p 0/1 p2p 2/2" {
		t.Fatalf("unresolved: %+v", rep.Unresolved)
	}
	var excl bytes.Buffer
	rep.WriteExclusions(&excl, "test list")
	if !strings.Contains(excl.String(), "# test list\n") || !strings.Contains(excl.String(), "repo__x-1  f2p 1/1 p2p 3/4\n") {
		t.Fatalf("exclusions:\n%s", excl.String())
	}
	if v := verdict(`{"valid": false}`); v != "invalid run" {
		t.Fatalf("verdict: %q", v)
	}
	var text bytes.Buffer
	rep.WriteText(&text)
	for _, want := range []string{"run r", "create", "run_tests", "barrier_s", "boom"} {
		if !strings.Contains(text.String(), want) {
			t.Errorf("text report lacks %q:\n%s", want, text.String())
		}
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("disk full") }

func TestRecorderKeepsFirstWriteError(t *testing.T) {
	rec := NewRecorder(failingWriter{})
	rec.Record(Event{RunID: "r", Event: EventCreate})
	rec.Record(Event{RunID: "r", Event: EventDelete})
	if err := rec.Err(); err == nil || err.Error() != "disk full" {
		t.Fatalf("Err = %v", err)
	}
	if NewRecorder(nil).Err() != nil {
		t.Fatal("a discarding recorder has no error")
	}
}

type spyWriter struct {
	buf    bytes.Buffer
	writes int
}

func (s *spyWriter) Write(p []byte) (int, error) {
	s.writes++
	return s.buf.Write(p)
}

func TestRecorderBufferedFlushAndClose(t *testing.T) {
	spy := &spyWriter{}
	rec := NewRecorder(spy)
	// Normal fine-grained events stay in the 64 KiB buffer until a boundary event or Flush/Close.
	rec.Record(Event{RunID: "r", Event: EventCreate, Env: "e1", DurMS: 10, OK: true})
	rec.Record(Event{RunID: "r", Event: EventStep, Name: "explore", Env: "e1", DurMS: 20, OK: true})
	if spy.writes != 0 {
		t.Fatalf("writes before boundary/flush = %d, want 0", spy.writes)
	}
	// Coarse boundary events (step_barrier, park, run) auto-flush immediately.
	rec.Record(Event{RunID: "r", Event: EventBarrier, Step: 1, DurMS: 30, OK: true, Count: 1})
	if spy.writes != 1 {
		t.Fatalf("writes after EventBarrier = %d, want 1", spy.writes)
	}
	rec.Record(Event{RunID: "r", Event: EventPark, Name: "suspend", Step: 1, DurMS: 15, OK: true, Count: 1})
	if spy.writes != 2 {
		t.Fatalf("writes after EventPark = %d, want 2", spy.writes)
	}
	rec.Record(Event{RunID: "r", Event: EventDelete, Env: "e1", DurMS: 5, OK: true})
	if spy.writes != 2 {
		t.Fatalf("writes after EventDelete = %d, want 2 (still buffered)", spy.writes)
	}
	if err := rec.Close(); err != nil {
		t.Fatalf("Close() = %v", err)
	}
	if spy.writes != 3 {
		t.Fatalf("writes after Close() = %d, want 3", spy.writes)
	}
	evs, err := ReadEvents(&spy.buf)
	if err != nil || len(evs) != 5 {
		t.Fatalf("ReadEvents = %d, %v; want 5 events", len(evs), err)
	}
}

func TestBuildAndSummarizeParity(t *testing.T) {
	var buf bytes.Buffer
	rec := NewRecorder(&buf)
	input := []Event{
		{RunID: "parity", Event: EventCreate, Env: "e1", Instance: "repo__a-1", DurMS: 110, OK: true},
		{RunID: "parity", Event: EventCreate, Env: "e2", Instance: "repo__a-2", DurMS: 210, OK: false, Err: "create boom"},
		{RunID: "parity", Event: EventTTFI, Env: "e1", Instance: "repo__a-1", Step: 1, DurMS: 950, OK: true, Attempts: 2},
		{RunID: "parity", Event: EventStep, Name: "grade", Env: "e1", Instance: "repo__a-1", Step: 1, DurMS: 45, OK: true, Reward: intp(0), Detail: "f2p 0/1 p2p 3/3"},
		{RunID: "parity", Event: EventStep, Name: "grade", Env: "e2", Instance: "repo__a-2", Step: 1, DurMS: 55, OK: true, Reward: intp(0), Tail: `{"valid": true, "resolved": false, "f2p": "0/2", "p2p": "1/1"}`},
		{RunID: "parity", Event: EventTask, Env: "e1", Instance: "repo__a-1", Step: 1, DurMS: 1000, OK: true, Reward: intp(0)},
		{RunID: "parity", Event: EventTask, Env: "e2", Instance: "repo__a-2", Step: 1, DurMS: 1200, OK: false},
		{RunID: "parity", Event: EventBarrier, Step: 1, DurMS: 1250, OK: true, Count: 2},
		{RunID: "parity", Event: EventPark, Name: "suspend", Step: 1, DurMS: 80, OK: true, Count: 1},
		{RunID: "parity", Event: EventWake, Env: "e1", Instance: "repo__a-1", Step: 2, DurMS: 35, OK: true, Attempts: 1},
		{RunID: "parity", Event: EventTask, Env: "e1", Instance: "repo__a-1", Step: 2, DurMS: 800, OK: true, Reward: intp(1)},
		{RunID: "parity", Event: EventRun, Name: "steps", DurMS: 2500, OK: false, Count: 3},
	}
	for _, e := range input {
		rec.Record(e)
	}
	if err := rec.Close(); err != nil {
		t.Fatal(err)
	}
	evs, err := ReadEvents(strings.NewReader(buf.String()))
	if err != nil {
		t.Fatal(err)
	}
	fromBuild := Build(evs)
	fromStream, err := Summarize(strings.NewReader(buf.String()))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(fromBuild, fromStream) {
		t.Fatalf("Build vs Summarize mismatch:\nBuild:     %+v\nSummarize: %+v", fromBuild, fromStream)
	}
	if fromStream.RunID != "parity" || fromStream.Mode != "steps" || fromStream.RunMS != 2500 {
		t.Fatalf("unexpected header: %+v", fromStream)
	}
	if fromStream.Tasks != 3 || fromStream.Failed != 1 || fromStream.Rewarded != 1 || fromStream.RewardRate != 1.0/3.0 {
		t.Fatalf("unexpected task totals: Tasks=%d Failed=%d Rewarded=%d RewardRate=%v",
			fromStream.Tasks, fromStream.Failed, fromStream.Rewarded, fromStream.RewardRate)
	}
	if len(fromStream.Errors) != 1 || fromStream.Errors[0] != (ErrorCount{Err: "create boom", Count: 1}) {
		t.Fatalf("unexpected errors: %+v", fromStream.Errors)
	}
	wantUnresolved := []Unresolved{
		{Instance: "repo__a-1", Reason: "f2p 0/1 p2p 3/3"},
		{Instance: "repo__a-2", Reason: "f2p 0/2 p2p 1/1"},
	}
	if !reflect.DeepEqual(fromStream.Unresolved, wantUnresolved) {
		t.Fatalf("unexpected unresolved: got %+v, want %+v", fromStream.Unresolved, wantUnresolved)
	}
	wantSteps := []StepStat{
		{Step: 1, Tasks: 2, Failed: 1, Rewarded: 0, Live: 2, BarrierMS: 1250, ParkMS: 80},
		{Step: 2, Tasks: 1, Failed: 0, Rewarded: 1, WakeP50MS: 35, WakeP95MS: 35},
	}
	if !reflect.DeepEqual(fromStream.Steps, wantSteps) {
		t.Fatalf("unexpected steps: got %+v, want %+v", fromStream.Steps, wantSteps)
	}
}

func TestWriteComparison(t *testing.T) {
	a := Build([]Event{
		{RunID: "a", Event: EventCreate, DurMS: 100, OK: true},
		{RunID: "a", Event: EventTTFI, DurMS: 900, OK: true, Attempts: 2},
		{RunID: "a", Event: EventTask, Step: 1, DurMS: 500, OK: true, Reward: intp(1)},
		{RunID: "a", Event: EventWake, Step: 1, DurMS: 40, OK: true},
		{RunID: "a", Event: EventBarrier, Step: 1, DurMS: 700, OK: true, Count: 3},
		{RunID: "a", Event: EventPark, Name: "suspend", Step: 1, DurMS: 100, OK: true, Count: 1},
		{RunID: "a", Event: EventRun, Name: "steps", DurMS: 2000, OK: true, Count: 1, Labels: map[string]string{"cluster": "east", "mode": "steps"}},
	})
	b := Build([]Event{
		{RunID: "b", Event: EventCreate, DurMS: 50, OK: true},
		{RunID: "b", Event: EventCreate, DurMS: 70, OK: false, Err: "boom"},
		{RunID: "b", Event: EventDelete, DurMS: 70, OK: false, Err: "boom"},
		{RunID: "b", Event: EventTask, DurMS: 400, OK: true, Reward: intp(1)}, // eval mode: step 0
		{RunID: "b", Event: EventRun, Name: "eval", DurMS: 1000, OK: true, Count: 1, Labels: map[string]string{"tasks": "operator"}},
	})
	var out bytes.Buffer
	WriteComparison(&out, []*Report{a, b}, []string{"runs/a.jsonl", "runs/b.jsonl"})
	text := out.String()
	for _, want := range []string{"100/100 n=1", "50/50 n=2 f=1", "900/900 n=1 r=1", "-/- n=1 f=1", "live=3 tasks=1 0.7/0.1 40/40"} {
		if !strings.Contains(text, want) {
			t.Errorf("comparison lacks %q:\n%s", want, text)
		}
	}
	if strings.Count(text, "cells:") != 1 || !strings.HasPrefix(text, "cells:") {
		t.Errorf("the legend must appear once, above the table:\n%s", text)
	}
	flat := strings.Join(strings.Fields(text), " ")
	if !strings.Contains(flat, "cluster east -") {
		t.Errorf("label row: want \"cluster east -\" in:\n%s", text)
	}
	// trace_captured sits beside mode: a traced run's latencies include SDK
	// trace overhead, so the comparison must say which runs were traced.
	if !strings.Contains(flat, "mode steps eval trace_captured false false reps 1 1") || strings.Count(flat, "mode ") != 1 {
		t.Errorf("want one mode row (the label repeats it), a trace_captured row and a reps row in:\n%s", text)
	}
	// An operator label named like a built-in row keeps its own row, prefixed.
	if !strings.Contains(flat, "label.tasks - operator") || strings.Count(flat, " tasks ") != 2 {
		t.Errorf("want a label.tasks row next to the tasks row in:\n%s", text)
	}
	// A run without the event, or without the step, shows a dash in its column.
	for _, label := range []string{"ttfi", "step 1"} {
		found := false
		for _, line := range strings.Split(text, "\n") {
			if strings.HasPrefix(line, label+" ") {
				found = true
				if !strings.HasSuffix(strings.TrimSpace(line), "-") {
					t.Errorf("%s row should end with a dash for run b: %q", label, line)
				}
			}
		}
		if !found {
			t.Errorf("no %s row:\n%s", label, text)
		}
	}
	header := strings.Split(text, "\n")[1]
	if fields := strings.Fields(header); len(fields) != 3 || fields[0] != "run" || fields[1] != "a" || fields[2] != "b" {
		t.Errorf("header row: %q", header)
	}

	// Two files with the same run id, or none, are told apart by file name,
	// and by the full path when the file names repeat too.
	same := Build([]Event{{RunID: "a", Event: EventCreate, DurMS: 1, OK: true}, {RunID: "a", Event: EventRun, Name: "eval", DurMS: 1, OK: true}})
	empty := Build(nil)
	got := columnLabels([]*Report{a, same, empty}, []string{"x/first.jsonl", "x/second.jsonl", ""})
	if want := []string{"first", "second", "run 3"}; strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("labels = %q, want %q", got, want)
	}
	got = columnLabels([]*Report{a, same}, []string{"east/run.jsonl", "west/run.jsonl"})
	if want := []string{"east/run.jsonl", "west/run.jsonl"}; strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("labels = %q, want %q", got, want)
	}

	// A step with no wake, the first one or -park none, shows a dash for wake.
	nowake := Build([]Event{
		{RunID: "n", Event: EventTask, Step: 1, DurMS: 500, OK: true, Reward: intp(1)},
		{RunID: "n", Event: EventBarrier, Step: 1, DurMS: 700, OK: true, Count: 1},
		{RunID: "n", Event: EventRun, Name: "steps", DurMS: 1000, OK: true, Count: 1},
	})
	out.Reset()
	WriteComparison(&out, []*Report{nowake}, []string{"n.jsonl"})
	if !strings.Contains(out.String(), "live=1 tasks=1 0.7/0.0 -/-") {
		t.Errorf("step without wakes:\n%s", out.String())
	}
}

func TestNodeCacheDelta(t *testing.T) {
	const scope = `otel_scope_name="go.ate.dev/substrate/internal/imagecache",otel_scope_version=""`
	req := func(node, outcome string, v int) string {
		return node + "\tate_imagecache_requests_total{ate_imagecache_outcome=\"" + outcome + "\"," + scope + "} " + strconv.Itoa(v) + "\n"
	}
	start := func(node string, unix int) string {
		return node + "\tprocess_start_time_seconds " + strconv.Itoa(unix) + "\n"
	}
	before := "n1\t# sampled 1000\n" + start("n1", 500) +
		"n1\t# HELP ate_imagecache_requests_total Number of image lookups\n" +
		req("n1", "hit", 10) + req("n1", "miss", 4) +
		"n1\tate_imagecache_requests_created{ate_imagecache_outcome=\"miss\"} 1.7e+09\n" + // not the counter
		"n2\t# sampled 1000\n" + start("n2", 500) + req("n2", "miss", 7) +
		"n3\t# sampled 1000\n" + start("n3", 500) + req("n3", "hit", 1)
	after := "n1\t# sampled 2000\n" + start("n1", 500) +
		req("n1", "hit", 12) + req("n1", "miss", 9) +
		"n1\tate_imagecache_requests_total{ate_imagecache_outcome=\"error\",error_type=\"429\"," + scope + "} 1\n" +
		"n2\t# sampled 2000\n" + start("n2", 1500) + req("n2", "miss", 2) + // atelet restarted: count from zero
		"n4\t# sampled 2000\n" + "n4\tprocess_start_time_seconds{otel_scope_name=\"x\"} 1.5e+03\n" + req("n4", "hit", 1) + req("n4", "miss", 3) + // node added after the before sample; labeled form
		"n6\t# sampled 2000\n" + start("n6", 400) + req("n6", "miss", 100) // older than the before sample: its before scrape failed
	b, err := ParseNodeCacheSample(strings.NewReader(before))
	if err != nil {
		t.Fatal(err)
	}
	a, err := ParseNodeCacheSample(strings.NewReader(after))
	if err != nil {
		t.Fatal(err)
	}
	if !b.Time.Equal(time.Unix(1000, 0)) || !b.Nodes["n1"].Equal(time.Unix(500, 0)) || b.Requests["n1"]["miss"] != 4 {
		t.Fatalf("before sample: %+v", b)
	}
	d := b.Delta(a)
	want := CacheDelta{Nodes: 1, Restarted: 1, Added: 1, Removed: 1, Skipped: 1, Hits: 3, Misses: 10, Errors: 1, NodesWithMisses: 3}
	if d != want {
		t.Fatalf("delta = %+v, want %+v", d, want)
	}
	for _, bad := range []string{
		"n1 ate_imagecache_requests_total{ate_imagecache_outcome=\"hit\"} 1\n",
		"n1\tate_imagecache_requests_total{otel_scope_name=\"x\"} 1\n",
		"n1\tate_imagecache_requests_total{ate_imagecache_outcome=\"hit\"} many\n",
		"n1\t# sampled soon\n",
	} {
		if _, err := ParseNodeCacheSample(strings.NewReader(bad)); err == nil {
			t.Errorf("line %q must be rejected", bad)
		}
	}

	rep := Build([]Event{
		{RunID: "r", Event: EventTTFI, DurMS: 100, OK: true},
		{RunID: "r", Event: EventTTFI, DurMS: 100, OK: true},
		{RunID: "r", Event: EventRun, Name: "eval", DurMS: 1000, OK: true, Count: 2},
	})
	rep.Cache = &d
	var text bytes.Buffer
	rep.WriteText(&text)
	want2 := "image cache during the run: 1 nodes differenced, 1 restarted, counted from zero, 1 added, counted from zero, 1 removed, left out, 1 with no before sample, left out; misses (cold pulls) 10 on 3 nodes, hits 3, errors 1; first commands 2, misses per first command 5.00"
	if !strings.Contains(text.String(), want2) {
		t.Fatalf("text report lacks %q:\n%s", want2, text.String())
	}
}

func TestJoinRestores(t *testing.T) {
	rec := func(ts, actor, errType string, phases string) string {
		e := ""
		if errType != "" {
			e = `,"error.type":"` + errType + `"`
		}
		return `{"time":"2026-10-21T` + ts + `Z","level":"INFO","msg":"Restore timing breakdown","ate.atespace":"ate-env","ate.actor.name":"` + actor +
			`","ate.actor.uid":"u","ate.template.name":"t","ate.snapshot.fidelity":"memory"` + e + phases + "}\n"
	}
	const total = `,"ate.actor.restore.duration.total":`
	log := `{"time":"2026-10-21T10:00:00Z","level":"INFO","msg":"Something else","ate.actor.name":"r-a-0"}` + "\n" +
		// The worker's own record: same message, other key prefix, skipped.
		`{"time":"2026-10-21T10:00:03Z","msg":"Restore timing breakdown","ate.actor.name":"r-a-0","ateworker.actor.restore.duration.total":2}` + "\n" +
		rec("09:00:00", "r-a-0", "", total+"1") + // an earlier run with the same names
		rec("10:00:01", "r-a-0", "", `,"ate.actor.restore.duration.manifest_fetch":0.1,"ate.actor.restore.duration.download":2,"ate.actor.restore.duration.oci_unpack":5,"ate.actor.restore.duration.worker_restore":1`+total+"8.1") +
		rec("10:03:00", "r-a-0", "", total+"1") + // inside the run, inside no window
		rec("10:05:01", "r-a-0", "", `,"ate.actor.restore.duration.download":0.5,"ate.actor.restore.duration.worker_restore":0.5`+total+"1") +
		rec("10:00:00.5", "r-b-0", "DeadlineExceeded", `,"ate.actor.restore.duration.download":30`+total+"30.5") +
		rec("10:00:40", "r-b-0", "", `,"ate.actor.restore.duration.download":3`+total+"4") +
		rec("10:00:18", "r-c-0", "", total+"2") +
		rec("10:10:01", "r-c-0", "", total+"1") +
		rec("10:20:01", "r-c-0", "", total+"1.5") + // its wake event failed
		rec("10:30:01", "r-c-0", "", `,"ate.actor.restore.duration.ateom_restore":0.4`+total+"1") + // an older atelet's phase name
		rec("10:00:02", "other-x-0", "", total+"1")
	timings, err := ParseRestoreTimings(strings.NewReader(log))
	if err != nil {
		t.Fatal(err)
	}
	if len(timings["r-a-0"]) != 4 || timings["r-a-0"][1].Phases["total"] != 8.1 || timings["r-b-0"][0].Err != "DeadlineExceeded" {
		t.Fatalf("timings: %+v", timings)
	}
	for _, bad := range []string{
		"not json\n",
		`{"time":"2026-10-21T10:00:00Z","msg":"Restore timing breakdown"` + total + "1}\n",
		`{"msg":"Restore timing breakdown","ate.actor.name":"x"` + total + "1}\n",
		`{"time":"garbage","msg":"Restore timing breakdown","ate.actor.name":"x"` + total + "1}\n",
	} {
		if _, err := ParseRestoreTimings(strings.NewReader(bad)); err == nil {
			t.Errorf("%q must be rejected", bad)
		}
	}

	at := func(s string) time.Time {
		v, _ := time.Parse(time.RFC3339, "2026-10-21T"+s+"Z")
		return v
	}
	events := []Event{
		{Time: at("10:00:10"), RunID: "r", Event: EventTTFIC, Env: "r-a-0", DurMS: 10100, OK: true},
		{Time: at("10:05:02"), RunID: "r", Event: EventWake, Env: "r-a-0", Step: 2, DurMS: 1500, OK: true},
		{Time: at("10:00:45"), RunID: "r", Event: EventTTFIC, Env: "r-b-0", DurMS: 46000, OK: true, Attempts: 2},
		{Time: at("10:00:20"), RunID: "r", Event: EventTTFIC, Env: "r-c-0", DurMS: 5000, OK: true},
		{Time: at("10:10:02"), RunID: "r", Event: EventWake, Env: "r-c-0", Step: 2, DurMS: 2000, OK: true},
		{Time: at("10:20:03"), RunID: "r", Event: EventWake, Env: "r-c-0", Step: 3, DurMS: 3000, OK: false, Err: "timeout"},
		{Time: at("10:30:02"), RunID: "r", Event: EventWake, Env: "r-c-0", Step: 4, DurMS: 2000, OK: true},
	}
	b := JoinRestores(events, timings)
	if b.OutsideRun != 1 || b.Unmatched != 1 || b.Unpaired != 1 {
		t.Fatalf("counts: %+v", b)
	}
	if b.First.Restores != 3 || b.First.Failed != 1 || b.First.FailedEvents != 0 {
		t.Fatalf("first: %+v", b.First)
	}
	if b.Wakes.Restores != 4 || b.Wakes.Failed != 0 || b.Wakes.FailedEvents != 1 {
		t.Fatalf("wakes: %+v", b.Wakes)
	}
	find := func(g RestoreGroup, phase string) PhaseStat {
		for _, p := range g.Phases {
			if p.Phase == phase {
				return p
			}
		}
		t.Fatalf("no %s in %+v", phase, g.Phases)
		return PhaseStat{}
	}
	if p := find(b.First, "download"); p.Count != 2 || p.MaxMS != 3000 {
		t.Fatalf("first download: %+v", p)
	}
	if p := find(b.First, "total"); p.Count != 3 || p.P50MS != 4000 || p.P90MS <= 0 || p.MaxMS != 8100 {
		t.Fatalf("first total: %+v", p)
	}
	if b.First.Phases[0].Phase != "manifest_fetch" || b.First.Phases[len(b.First.Phases)-1].Phase != "total" {
		t.Fatalf("first phase order: %+v", b.First.Phases)
	}
	// outside = event span - total: a 10100-8100, b 46000-4000, c 5000-2000.
	if o := b.First.Outside; o == nil || o.Count != 3 || o.P50MS != 3000 || o.MaxMS != 42000 {
		t.Fatalf("first outside: %+v", o)
	}
	// Wakes: a 1500-1000, c 2000-1000, c 2000-1000; the failed wake's restore is left out.
	if o := b.Wakes.Outside; o == nil || o.Count != 3 || o.P50MS != 1000 || o.MaxMS != 1000 {
		t.Fatalf("wake outside: %+v", o)
	}
	n := len(b.Wakes.Phases)
	if n < 2 || b.Wakes.Phases[n-1].Phase != "ateom_restore" || b.Wakes.Phases[n-2].Phase != "total" {
		t.Fatalf("unknown phase must follow the known ones: %+v", b.Wakes.Phases)
	}
	rep := Build(events)
	rep.Restores = b
	var text bytes.Buffer
	rep.WriteText(&text)
	flat := strings.Join(strings.Fields(text.String()), " ")
	for _, want := range []string{"1 records before or after this run", "1 records for actors not in this run", "1 records inside no ttfi or wake window", "first failed 1", "wake failed_events 1", "wake total 4"} {
		if !strings.Contains(flat, want) {
			t.Errorf("text report lacks %q:\n%s", want, text.String())
		}
	}
}

func TestBuildPoolsStepsAcrossRuns(t *testing.T) {
	// Two reps of one arm merged: per-step figures become medians, counts sum.
	rep := Build([]Event{
		{RunID: "r1", Event: EventTask, Step: 1, DurMS: 500, OK: true, Reward: intp(1)},
		{RunID: "r1", Event: EventBarrier, Step: 1, DurMS: 600, OK: true, Count: 2},
		{RunID: "r1", Event: EventPark, Name: "suspend", Step: 1, DurMS: 100, OK: true, Count: 2},
		{RunID: "r1", Event: EventRun, Name: "steps", DurMS: 1000, OK: true, Count: 1, Labels: map[string]string{"arm": "pull"}},
		{RunID: "r2", Event: EventTask, Step: 1, DurMS: 400, OK: true, Reward: intp(1)},
		{RunID: "r2", Event: EventBarrier, Step: 1, DurMS: 800, OK: true, Count: 4},
		{RunID: "r2", Event: EventPark, Name: "suspend", Step: 1, DurMS: 300, OK: true, Count: 4},
		{RunID: "r2", Event: EventRun, Name: "steps", DurMS: 1200, OK: true, Count: 1, Labels: map[string]string{"arm": "other"}},
	})
	if len(rep.Steps) != 1 {
		t.Fatalf("steps: %+v", rep.Steps)
	}
	s := rep.Steps[0]
	// Counts add up, durations take the median.
	if s.Tasks != 2 || s.Live != 6 || s.BarrierMS != 700 || s.ParkMS != 200 {
		t.Fatalf("pooled step: %+v (want tasks 2, live 6, barrier 700, park 200)", s)
	}
	if rep.Reps != 2 || strings.Join(rep.Runs, ",") != "r1,r2" || rep.RunMS != 1100 || rep.Mode != "steps" {
		t.Fatalf("reps %d runs %v run_ms %v mode %q, want 2, r1,r2, 1100 (the median), steps", rep.Reps, rep.Runs, rep.RunMS, rep.Mode)
	}
	if rep.Labels["arm"] != "pull|other" {
		t.Fatalf("a label that differs across the reps shows every value: %v", rep.Labels)
	}
}

func TestMedian(t *testing.T) {
	for _, tc := range []struct {
		in   []float64
		want float64
	}{{nil, 0}, {[]float64{7}, 7}, {[]float64{4, 1, 3}, 3}, {[]float64{800, 600}, 700}, {[]float64{1, 2, 3, 4}, 2.5}} {
		if got := median(append([]float64(nil), tc.in...)); got != tc.want {
			t.Errorf("median(%v) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

func TestPool(t *testing.T) {
	run := func(id string, labels map[string]string, events ...Event) []Event {
		out := append([]Event{{RunID: id, Event: EventCreate, DurMS: 100, OK: true}}, events...)
		return append(out, Event{RunID: id, Event: EventRun, Name: "eval", DurMS: 1000, OK: true, Count: 1, Labels: labels})
	}
	same := map[string]string{"mode": "eval", "width": "2", "commit": "aaa"}
	other := map[string]string{"mode": "eval", "width": "2", "commit": "bbb"}
	domain := map[string]string{"mode": "eval", "width": "2", "domain_width": "2"}
	rep, err := Pool([][]Event{run("r1", same), run("r2", other)})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Reps != 2 || strings.Join(rep.Runs, ",") != "r1,r2" || rep.Labels["commit"] != "aaa|bbb" || rep.Labels["width"] != "2" {
		t.Fatalf("pooled: reps %d runs %v labels %v", rep.Reps, rep.Runs, rep.Labels)
	}
	for _, tc := range []struct {
		name string
		runs [][]Event
		err  string
	}{
		{"no run event", [][]Event{run("r1", same), {{RunID: "r2", Event: EventCreate, DurMS: 1, OK: true}}}, "rep 2 has no run event"},
		{"run id twice", [][]Event{run("r1", same), run("r1", same)}, `rep 2 repeats run id "r1" of rep 1`},
		{"other workload", [][]Event{run("r1", same), run("r2", map[string]string{"mode": "eval", "width": "3"})}, `rep 2 differs from rep 1 in width ("3", "2")`},
		{"no loader labels", [][]Event{run("r1", same), run("r2", nil)}, `rep 2 (run "r2") has no loader labels`},
		{"other domain width", [][]Event{run("r1", domain), run("r2", map[string]string{"mode": "eval", "width": "2", "domain_width": "3"})}, `rep 2 differs from rep 1 in domain_width ("3", "2")`},
		{"no domain width", [][]Event{run("r1", domain), run("r2", same)}, `rep 2 differs from rep 1 in domain_width ("", "2")`},
		{"two runs in one file", [][]Event{append(run("r1", same), run("r2", same)...)}, "rep 1 holds 2 run events"},
		{"other -set value", [][]Event{run("r1", same), run("r2", map[string]string{"mode": "eval", "width": "2", "set.READ_FILES": "10"})}, `rep 2 differs from rep 1 in set.READ_FILES ("10", "")`},
	} {
		if _, err := Pool(tc.runs); err == nil || !strings.Contains(err.Error(), tc.err) {
			t.Errorf("%s: err = %v, want %q", tc.name, err, tc.err)
		}
	}
}

func TestSlowest(t *testing.T) {
	events := []Event{
		{Event: EventTTFIC, Env: "e1", Instance: "i1", DurMS: 10, OK: true},
		{Event: EventTTFIC, Env: "e2", Instance: "i2", DurMS: 30, OK: true, Attempts: 2},
		{Event: EventTTFIC, Env: "e3", Instance: "i3", DurMS: 20, OK: true},
		{Event: EventTTFIC, Env: "e4", Instance: "i4", DurMS: 99, OK: false},
		{Event: EventWake, Env: "e1", Step: 2, DurMS: 5, OK: true},
		{Event: EventWake, Env: "e2", Step: 2, DurMS: 7, OK: true},
	}
	got := Slowest(events, 2)
	if len(got) != 4 || got[0].Env != "e2" || got[0].Attempts != 2 || got[1].Env != "e3" || got[2].Event != EventWake || got[2].Env != "e2" || got[3].Env != "e1" {
		t.Fatalf("slowest: %+v", got)
	}
	rep := Build(events)
	rep.Slowest = got
	var text bytes.Buffer
	rep.WriteText(&text)
	if flat := strings.Join(strings.Fields(text.String()), " "); !strings.Contains(flat, "slowest first commands and wakes: event env instance step ms attempts ttfic e2 i2 0 30 2") {
		t.Fatalf("slowest table:\n%s", text.String())
	}
}

func TestBuildInterferenceSummaryMultiJob(t *testing.T) {
	t0 := time.Date(2026, 10, 21, 10, 0, 0, 0, time.UTC)
	events := []Event{
		{Time: t0.Add(100 * time.Millisecond), RunID: "r", Job: "job-a", Event: EventCreate, DurMS: 50, OK: true, Source: "warm_pool"},
		{Time: t0.Add(200 * time.Millisecond), RunID: "r", Job: "job-a", Event: EventTask, Step: 1, DurMS: 100, OK: true, Reward: intp(1)},
		{Time: t0.Add(500 * time.Millisecond), RunID: "r", Job: "job-a", Event: EventBarrier, Step: 1, DurMS: 500, OK: true, Count: 1},
		{Time: t0.Add(150 * time.Millisecond), RunID: "r", Job: "job-b", Event: EventCreate, DurMS: 60, OK: true, Source: "cold_start"},
		{Time: t0.Add(250 * time.Millisecond), RunID: "r", Job: "job-b", Event: EventTask, Step: 1, DurMS: 120, OK: true, Reward: intp(1)},
		{Time: t0.Add(450 * time.Millisecond), RunID: "r", Job: "job-b", Event: EventBarrier, Step: 1, DurMS: 400, OK: true, Count: 1},
	}
	rep := Build(events)
	if rep.Interference == nil {
		t.Fatal("expected non-nil Interference summary for overlapping multi-job steps")
	}
	if rep.Interference.OverlapWindowCount == 0 {
		t.Fatalf("expected OverlapWindowCount > 0, got %+v", rep.Interference)
	}
	if rep.AcquisitionSources["warm_pool"] != 1 || rep.AcquisitionSources["cold_start"] != 1 {
		t.Fatalf("unexpected AcquisitionSources: %+v", rep.AcquisitionSources)
	}
}

func TestActiveVsPausedSandboxesAndConcurrencyCap(t *testing.T) {
	t0 := time.Date(2026, 10, 27, 0, 0, 0, 0, time.UTC)
	events := []Event{
		{Time: t0.Add(10 * time.Millisecond), RunID: "warm", Event: EventCreate, Env: "e1", Step: 1, DurMS: 50, OK: true},
		{Time: t0.Add(20 * time.Millisecond), RunID: "warm", Event: EventCreate, Env: "e2", Step: 1, DurMS: 60, OK: true},
		{Time: t0.Add(100 * time.Millisecond), RunID: "warm", Event: EventTask, Env: "e1", Step: 1, DurMS: 80, OK: true, Reward: intp(1)},
		{Time: t0.Add(110 * time.Millisecond), RunID: "warm", Event: EventTask, Env: "e2", Step: 1, DurMS: 90, OK: true, Reward: intp(1)},
		{Time: t0.Add(120 * time.Millisecond), RunID: "warm", Event: EventBarrier, Step: 1, DurMS: 120, OK: true, Count: 2, StandingPoolSize: 2},
		{Time: t0.Add(140 * time.Millisecond), RunID: "warm", Event: EventSuspend, Env: "e1", Step: 1, DurMS: 20, OK: true, SizeMB: 128},
		{Time: t0.Add(150 * time.Millisecond), RunID: "warm", Event: EventSuspend, Env: "e2", Step: 1, DurMS: 25, OK: true, SizeMB: 132},
		{Time: t0.Add(160 * time.Millisecond), RunID: "warm", Event: EventPark, Name: "suspend-sync", Step: 1, DurMS: 30, OK: true, StandingPoolSize: 2},
		{Time: t0.Add(200 * time.Millisecond), RunID: "warm", Event: EventWake, Env: "e1", Step: 2, DurMS: 15, OK: true},
		{Time: t0.Add(210 * time.Millisecond), RunID: "warm", Event: EventTask, Env: "e1", Step: 2, DurMS: 70, OK: true, Reward: intp(1)},
		{Time: t0.Add(220 * time.Millisecond), RunID: "warm", Event: EventBarrier, Step: 2, DurMS: 80, OK: true, Count: 1, StandingPoolSize: 2},
		{Time: t0.Add(250 * time.Millisecond), RunID: "warm", Event: EventRun, Name: "steps", DurMS: 250, OK: true, StandingPoolSize: 2},
	}
	rep := Build(events)
	if rep.PeakActiveSandboxes != 2 || rep.PeakParkedSandboxes != 2 {
		t.Fatalf("unexpected peak active/paused sandboxes: active=%d paused=%d", rep.PeakActiveSandboxes, rep.PeakParkedSandboxes)
	}
	sys := &schema.SystemDescription{
		SchemaVersion: schema.SchemaVersion,
		Cluster:       "test-cluster",
		SandboxFootprint: &schema.SandboxFootprint{
			CPU:       2,
			MemoryGiB: 6,
		},
	}
	meas := &schema.Measurements{
		SchemaVersion: schema.SchemaVersion,
		ServerSummary: map[string]schema.MetricSummary{
			"active_sandboxes":        {Count: 1, P50: 1},
			"parked_sandboxes":        {Count: 1, P50: 1},
			"total_sandboxes":         {Count: 1, P50: 2},
			"worker_node_count":       {Count: 1, P50: 10},
			"worker_allocatable_vcpu": {Count: 1, P50: 318.5},
			"worker_allocatable_gib":  {Count: 1, P50: 1172.29},
		},
	}
	rep.AttachClusterTelemetry(sys, meas)
	if rep.HardwareCost == nil {
		t.Fatal("expected non-nil HardwareCost")
	}
	if rep.HardwareCost.ActiveSandboxes != 1 || rep.HardwareCost.PausedSandboxes != 1 || rep.HardwareCost.ParkedSandboxes != 1 || rep.HardwareCost.TotalSandboxes != 2 {
		t.Fatalf("unexpected active/paused/total sandboxes: %+v", rep.HardwareCost)
	}
	if rep.HardwareCost.PeakActiveSandboxes != 2 || rep.HardwareCost.PeakParkedSandboxes != 2 {
		t.Fatalf("unexpected peak active/paused in HardwareCost: %+v", rep.HardwareCost)
	}
	// 10 nodes * min(floor(31.85/2)=15, floor(117.229/6)=19) = 150 concurrent sandboxes cap.
	if rep.HardwareCost.MaxConcurrentSandboxesCap != 150 || sys.MaxConcurrentSandboxesCap != 150 {
		t.Fatalf("unexpected MaxConcurrentSandboxesCap: hc=%d sys=%d, want 150", rep.HardwareCost.MaxConcurrentSandboxesCap, sys.MaxConcurrentSandboxesCap)
	}
	if len(rep.Steps) != 2 || rep.Steps[0].ActiveSandboxes != 2 || rep.Steps[0].PausedSandboxes != 2 {
		t.Fatalf("unexpected step[0] active/paused sandboxes: %+v", rep.Steps)
	}
	if rep.LifecyclePolicy == nil || rep.LifecyclePolicy.Mode != "warm_pool" || rep.LifecyclePolicy.ParkMode != "suspend-sync" || rep.LifecyclePolicy.PerStepWarming != "wake_on_demand" {
		t.Fatalf("unexpected LifecyclePolicy for warm run: %+v", rep.LifecyclePolicy)
	}
}

// With no task, barrier or pool size, the two peaks come from the counts that
// markEnvState keeps: an environment that leaves a state no longer counts in it.
func TestPeakActiveAndParkedSandboxesAcrossTransitions(t *testing.T) {
	t0 := time.Date(2026, 10, 27, 0, 0, 0, 0, time.UTC)
	var events []Event
	add := func(event, env string) {
		events = append(events, Event{Time: t0.Add(time.Duration(len(events)) * time.Second), RunID: "r", Event: event, Env: env, DurMS: 10, OK: true})
	}
	for _, env := range []string{"e1", "e2", "e3"} {
		add(EventCreate, env) // active 3
	}
	add(EventSuspend, "e1")
	add(EventSuspend, "e2") // active 1, parked 2
	for range 3 {
		add(EventWake, "e1") // active 2, parked 1
		add(EventSuspend, "e1")
		add(EventWake, "e2")
		add(EventSuspend, "e2")
	}
	add(EventDelete, "e1") // parked 1
	add(EventDelete, "e3") // active 0
	add(EventCreate, "e4")
	add(EventCreate, "e5") // active 2
	add(EventSuspend, "e4")
	add(EventDelete, "e2")
	add(EventDelete, "e4")
	add(EventDelete, "e5")
	rep := Build(events)
	if rep.PeakActiveSandboxes != 3 || rep.PeakParkedSandboxes != 2 {
		t.Fatalf("peak active=%d parked=%d, want 3 and 2", rep.PeakActiveSandboxes, rep.PeakParkedSandboxes)
	}
}

func TestBuildMultiJobWorkingSetAndRunDuration(t *testing.T) {
	t0 := time.Date(2026, 11, 3, 12, 0, 0, 0, time.UTC)
	events := []Event{
		{
			Time: t0.Add(100 * time.Millisecond), RunID: "swe-shard", Job: "swe",
			Event: EventTask, Step: 1, DurMS: 800, OK: true, Reward: intp(1),
		},
		{
			Time: t0.Add(900 * time.Millisecond), RunID: "swe-shard", Job: "swe",
			Event: EventBarrier, Step: 1, DurMS: 900, OK: true, Count: 4,
			WorkingSetHits: 4, WorkingSetMisses: 0, WorkingSetHitRate: 1.0,
			StandingPoolSize: 4, Created: 4, Reused: 4, Retired: 4, PrefetchLeadMarginMS: 25,
		},
		{
			Time: t0.Add(950 * time.Millisecond), RunID: "swe-shard", Job: "swe",
			Event: EventRun, Name: "steps", DurMS: 950, OK: true,
			WorkingSetHits: 4, WorkingSetMisses: 0, WorkingSetHitRate: 1.0,
			StandingPoolSize: 4, Created: 4, Reused: 4, Retired: 4, PrefetchLeadMarginMS: 25,
		},
		{
			Time: t0.Add(120 * time.Millisecond), RunID: "r2e-shard", Job: "r2e",
			Event: EventTask, Step: 1, DurMS: 1100, OK: true, Reward: intp(1),
		},
		{
			Time: t0.Add(1300 * time.Millisecond), RunID: "r2e-shard", Job: "r2e",
			Event: EventBarrier, Step: 1, DurMS: 1300, OK: true, Count: 6,
			WorkingSetHits: 3, WorkingSetMisses: 3, WorkingSetHitRate: 0.5,
			StandingPoolSize: 6, Created: 6, Reused: 3, Retired: 6, PrefetchLeadMarginMS: 40,
		},
		{
			Time: t0.Add(1400 * time.Millisecond), RunID: "r2e-shard", Job: "r2e",
			Event: EventRun, Name: "steps", DurMS: 1400, OK: true,
			WorkingSetHits: 3, WorkingSetMisses: 3, WorkingSetHitRate: 0.5,
			StandingPoolSize: 6, Created: 6, Reused: 3, Retired: 6, PrefetchLeadMarginMS: 40,
		},
	}
	rep := Build(events)
	if rep.RunMS != 1400 {
		t.Fatalf("multi-job RunMS = %v, want max shard duration 1400", rep.RunMS)
	}
	if rep.WorkingSetHits != 7 || rep.WorkingSetMisses != 3 {
		t.Fatalf("multi-job hits/misses = %d/%d, want 7/3", rep.WorkingSetHits, rep.WorkingSetMisses)
	}
	if math.Abs(rep.WorkingSetHitRate-0.7) > 1e-6 {
		t.Fatalf("multi-job hit rate = %v, want 0.7", rep.WorkingSetHitRate)
	}
	if rep.StandingPoolSize != 10 || rep.Created != 10 || rep.Reused != 7 || rep.Retired != 10 {
		t.Fatalf("multi-job pool/created/reused/retired = %d/%d/%d/%d, want 10/10/7/10",
			rep.StandingPoolSize, rep.Created, rep.Reused, rep.Retired)
	}
	if rep.PrefetchLeadMarginMS != 65 {
		t.Fatalf("multi-job PrefetchLeadMarginMS = %v, want 65", rep.PrefetchLeadMarginMS)
	}
	if len(rep.Steps) != 1 || rep.Steps[0].BarrierMS != 1300 || rep.Steps[0].WorkingSetHits != 7 || rep.Steps[0].StandingPoolSize != 10 {
		t.Fatalf("multi-job step[0] = %+v, want barrier=1300 hits=7 pool=10", rep.Steps)
	}
}

// A -park-each run parks inside the barrier and records no park event, so
// the report takes the park mode from the run's park label: report.json,
// the lifecycle policy and the setup table all name the mode the run used.
func TestParkEachRunReportsParkMode(t *testing.T) {
	for _, park := range []Park{ParkSuspendAsync, ParkSuspendSync} {
		t.Run(string(park), func(t *testing.T) {
			f := newFake()
			var out bytes.Buffer
			cfg := baseConfig(t, f, &out)
			cfg.Mode = ModeSteps
			cfg.Rollouts = 1
			cfg.Steps = 2
			cfg.Park = park
			cfg.ParkEach = true
			if _, err := Run(context.Background(), cfg); err != nil {
				t.Fatal(err)
			}
			rep := Build(parseEvents(t, out.String()))
			for _, s := range rep.Stats {
				if s.Event == EventPark {
					t.Fatalf("-park-each recorded a park event %q", s.Name)
				}
			}
			if st, ok := rep.StatFor(EventSuspend, ""); !ok || st.Count == 0 {
				t.Fatal("no suspend events: the fallback would not be exercised")
			}
			if rep.ParkMode != string(park) {
				t.Fatalf("park_mode %q, want %s from the park label", rep.ParkMode, park)
			}
			if rep.LifecyclePolicy == nil || rep.LifecyclePolicy.ParkMode != string(park) {
				t.Fatalf("lifecycle policy %+v, want park_mode %s", rep.LifecyclePolicy, park)
			}
			js, err := json.Marshal(rep)
			if err != nil {
				t.Fatal(err)
			}
			if want := `"park_mode":"` + string(park) + `"`; !strings.Contains(string(js), want) {
				t.Fatalf("report.json lacks %s", want)
			}
			rep.AttachClusterTelemetry(&schema.SystemDescription{SchemaVersion: schema.SchemaVersion}, nil)
			var md bytes.Buffer
			rep.WriteMarkdown(&md)
			if want := "(`park_mode=" + string(park) + "`"; !strings.Contains(md.String(), want) {
				t.Fatalf("lifecycle table lacks %s:\n%s", want, md.String())
			}
		})
	}
}

func TestMultiJobRunTagsMergeAndClusterTelemetry(t *testing.T) {
	t0 := time.Date(2026, 11, 6, 18, 0, 0, 0, time.UTC)
	imgR2E1 := "us-central1-docker.pkg.dev/p/r2e/a@sha256:" + strings.Repeat("a", 64)
	imgR2E2 := "us-central1-docker.pkg.dev/p/r2e/b@sha256:" + strings.Repeat("b", 64)
	imgSWE1 := "us-central1-docker.pkg.dev/p/swe/c@sha256:" + strings.Repeat("c", 64)

	events := []Event{
		{Time: t0.Add(10 * time.Millisecond), RunID: "arm-r2e", Job: "r2e", Task: 0, Step: 1, Instance: "r2e-1", Image: imgR2E1, Env: "arm-r2e-0", Event: EventTask, DurMS: 100, OK: true, Reward: intp(1)},
		{Time: t0.Add(20 * time.Millisecond), RunID: "arm-r2e", Job: "r2e", Task: 1, Step: 1, Instance: "r2e-2", Image: imgR2E2, Env: "arm-r2e-1", Event: EventTask, DurMS: 110, OK: true, Reward: intp(1)},
		{Time: t0.Add(30 * time.Millisecond), RunID: "arm-swe", Job: "swe", Task: 0, Step: 1, Instance: "swe-1", Image: imgSWE1, Env: "arm-swe-0", Event: EventTask, DurMS: 120, OK: true, Reward: intp(1)},
		{
			Time: t0.Add(150 * time.Millisecond), RunID: "arm-r2e", Job: "r2e", Event: EventRun, Name: "steps", DurMS: 150, OK: true, Count: 4,
			Labels: map[string]string{"mode": "steps", "strategy": "naive", "park": "suspend"},
			Tags: map[string]string{
				"dataset":                    "/var/run/ko/r2e-dataset.jsonl",
				"guest_image":                imgR2E1,
				"load_tasks":                 "2",
				"load_group_size":            "2",
				"load_steps":                 "1",
				"load_tasks_per_step":        "2",
				"load_trajectories_per_step": "4",
				"load_max_concurrent":        "120",
				"load_distinct_images":       "2",
				"load_repeat":                "1",
			},
		},
		{
			Time: t0.Add(180 * time.Millisecond), RunID: "arm-swe", Job: "swe", Event: EventRun, Name: "steps", DurMS: 180, OK: true, Count: 2,
			Labels: map[string]string{"mode": "steps", "strategy": "naive", "park": "suspend"},
			Tags: map[string]string{
				"dataset":                    "/var/run/ko/swe-dataset.jsonl",
				"guest_image":                imgSWE1,
				"load_tasks":                 "1",
				"load_group_size":            "2",
				"load_steps":                 "1",
				"load_tasks_per_step":        "1",
				"load_trajectories_per_step": "2",
				"load_max_concurrent":        "80",
				"load_distinct_images":       "1",
				"load_repeat":                "1",
			},
		},
	}

	rep := Build(events)
	if got := rep.RunTags["dataset"]; got != "r2e-dataset+swe-dataset" {
		t.Fatalf("merged dataset tag = %q, want r2e-dataset+swe-dataset", got)
	}
	if got := rep.RunTags["load_max_concurrent"]; got != "200" {
		t.Fatalf("load_max_concurrent = %q, want 200", got)
	}
	if got := rep.RunTags["load_trajectories_per_step"]; got != "6" {
		t.Fatalf("load_trajectories_per_step = %q, want 6", got)
	}
	if got := rep.RunTags["load_distinct_images"]; got != "3" {
		t.Fatalf("load_distinct_images = %q, want 3", got)
	}

	sys := &schema.SystemDescription{SchemaVersion: schema.SchemaVersion}
	rep.AttachClusterTelemetry(sys, nil)
	if sys.DatasetRevision != "r2e-dataset+swe-dataset" {
		t.Fatalf("sys.DatasetRevision = %q, want r2e-dataset+swe-dataset", sys.DatasetRevision)
	}
	if sys.Load == nil || sys.Load.Tasks != 3 || sys.Load.GroupSize != 2 || sys.Load.TrajectoriesPerStep != 6 || sys.Load.MaxConcurrent != 200 || sys.Load.DistinctImages != 3 {
		t.Fatalf("unexpected sys.Load: %+v", sys.Load)
	}
}

func TestBuildRestoreBreakdownFromSummary_OutsideUsesTTFIC(t *testing.T) {
	rep := &Report{
		Stats: []Stat{
			{Event: EventTTFI, Count: 1, P50MS: 1000, P90MS: 1000, P95MS: 1000, MaxMS: 1000},
			{Event: EventTTFIC, Count: 1, P50MS: 12000, P90MS: 12000, P95MS: 12000, MaxMS: 12000},
		},
	}
	ss := map[string]schema.MetricSummary{
		"restore_total_ms": {Count: 1, P50: 10000, P90: 10000, P95: 10000, Max: 10000},
	}
	rb := buildRestoreBreakdownFromSummary(rep, ss)
	if rb == nil || rb.First.Outside == nil {
		t.Fatalf("expected restore breakdown with Outside stat")
	}
	// TTFIC is 12000 and restore_total_ms is 10000, so outside is 2000;
	// reading TTFI (1000) would clamp outside to 0.
	if rb.First.Outside.P50MS != 2000 {
		t.Errorf("expected outside P50MS to be 2000 (computed from TTFIC), got %v", rb.First.Outside.P50MS)
	}
}

func TestStatSourceIsSet(t *testing.T) {
	rep := Build([]Event{Event{Event: EventTTFI, OK: true}})
	if len(rep.Stats) == 0 {
		t.Fatalf("expected stats")
	}
	if rep.Stats[0].Source != "events" {
		t.Errorf("expected source to be events, got %v", rep.Stats[0].Source)
	}
}

// loadOrSummarizeWhole is LoadOrSummarizeReport as it was before it streamed
// events files: it reads the whole file.
func loadOrSummarizeWhole(path string) (*Report, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) > 0 && trimmed[0] == '{' && !bytes.Contains(trimmed, []byte("\n{")) {
		var rep Report
		if err := json.Unmarshal(trimmed, &rep); err == nil && (len(rep.Stats) > 0 || rep.Tasks > 0 || len(rep.Jobs) > 0) {
			NormalizeLegacyReport(&rep)
			return &rep, nil
		}
	}
	return Summarize(bytes.NewReader(raw))
}

// LoadOrSummarizeReport gives the report or the error that reading the whole
// file gave, for a report.json and for an events file.
func TestLoadOrSummarizeReportMatchesWholeFileRead(t *testing.T) {
	t0 := time.Date(2026, 10, 27, 0, 0, 0, 0, time.UTC)
	events := []Event{
		{Time: t0.Add(1 * time.Second), RunID: "r", Event: EventCreate, Env: "e1", DurMS: 50, OK: true},
		{Time: t0.Add(2 * time.Second), RunID: "r", Event: EventTask, Env: "e1", DurMS: 900, OK: true, Reward: intp(1)},
		{Time: t0.Add(3 * time.Second), RunID: "r", Event: EventTask, Env: "e1", DurMS: 800, OK: false, Err: "exit 1"},
		{Time: t0.Add(4 * time.Second), RunID: "r", Event: EventRun, Name: "eval", DurMS: 4000, OK: true, Count: 2},
	}
	var lines []string
	for _, e := range events {
		b, err := json.Marshal(e)
		if err != nil {
			t.Fatal(err)
		}
		lines = append(lines, string(b))
	}
	jsonl := strings.Join(lines, "\n")
	rep := Build(events)
	rep.HardwareCost = &HardwareCostSummary{TotalSandboxes: 1}
	pretty, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	oneLine, err := json.Marshal(rep)
	if err != nil {
		t.Fatal(err)
	}
	const loaded, summarized = "post-audit-v2", "post-audit-v1"
	cases := []struct {
		name, content string
		era           string // the report's schema era; "" for an error
		tasks         int
	}{
		{"report.json, pretty-printed", string(pretty) + "\n", loaded, 2},
		{"report.json, one line", string(oneLine), loaded, 2},
		{"report.json, one line between blank lines", "\n \n" + string(oneLine) + "\n\n", loaded, 2},
		{"legacy report", `{"run":"old","tasks":200,"failed":3,"stats":[{"event":"ttfi","count":200}]}` + "\n", "pre-audit-legacy", 200},
		{"events, final newline", jsonl + "\n", summarized, 2},
		{"events, no final newline", jsonl, summarized, 2},
		{"events, CRLF", strings.ReplaceAll(jsonl, "\n", "\r\n") + "\r\n", summarized, 2},
		{"events, leading blank lines", "\n  \n\n" + jsonl + "\n", summarized, 2},
		{"events, leading empty lines", "\n\n" + jsonl + "\n", summarized, 2},
		{"events, second line indented", lines[0] + "\n " + lines[1] + "\n", summarized, 1},
		{"one event", lines[1] + "\n", summarized, 1},
		{"one event, no final newline", lines[1], summarized, 1},
		{"a JSON object that is no report", `{"foo":1}` + "\n", summarized, 0},
		{"empty file", "", summarized, 0},
		{"blank lines only", "\n \n", summarized, 0},
		{"events, third line does not parse", lines[0] + "\n" + lines[1] + "\n{not json\n" + lines[2] + "\n", "", 0},
		{"events, second line does not parse", lines[0] + "\n{not json\n", "", 0},
		{"events, first line does not parse", "not json\n" + lines[0] + "\n", "", 0},
	}
	dir := t.TempDir()
	for i, tc := range cases {
		path := filepath.Join(dir, strconv.Itoa(i))
		if err := os.WriteFile(path, []byte(tc.content), 0o644); err != nil {
			t.Fatal(err)
		}
		got, gotErr := LoadOrSummarizeReport(path)
		want, wantErr := loadOrSummarizeWhole(path)
		if (gotErr == nil) != (wantErr == nil) || gotErr != nil && gotErr.Error() != wantErr.Error() {
			t.Errorf("%s: error %v, want %v", tc.name, gotErr, wantErr)
			continue
		}
		if (gotErr != nil) != (tc.era == "") {
			t.Errorf("%s: error %v, want era %q", tc.name, gotErr, tc.era)
			continue
		}
		if gotErr != nil {
			continue
		}
		if got.SchemaEra != tc.era || got.Tasks != tc.tasks {
			t.Errorf("%s: era %q with %d tasks, want %q with %d", tc.name, got.SchemaEra, got.Tasks, tc.era, tc.tasks)
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: the report differs from that of the whole-file read", tc.name)
		}
	}
	for _, path := range []string{filepath.Join(dir, "absent"), dir} {
		_, gotErr := LoadOrSummarizeReport(path)
		_, wantErr := loadOrSummarizeWhole(path)
		if gotErr == nil || wantErr == nil || gotErr.Error() != wantErr.Error() {
			t.Errorf("%s: error %v, want %v", path, gotErr, wantErr)
		}
	}
}

// LoadOrSummarizeReport does not hold an events file in memory: on an 8 MB
// file, nearly all of it blank lines, it allocates a small part of the size.
func TestLoadOrSummarizeReportStreamsAnEventsFile(t *testing.T) {
	const size = 8 << 20
	path := filepath.Join(t.TempDir(), "events.jsonl")
	event := `{"ts":"2026-10-27T00:00:01Z","run":"r","event":"create","env":"e1","dur_ms":50,"ok":true}` + "\n"
	blank := strings.Repeat(" ", 4095) + "\n"
	if err := os.WriteFile(path, []byte(event+event+strings.Repeat(blank, size/len(blank))), 0o644); err != nil {
		t.Fatal(err)
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	rep, err := LoadOrSummarizeReport(path)
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatal(err)
	}
	if st, ok := rep.StatFor(EventCreate, ""); !ok || st.Count != 2 {
		t.Fatalf("create stat %+v (ok=%v), want 2 events", st, ok)
	}
	if got := after.TotalAlloc - before.TotalAlloc; got > size/2 {
		t.Fatalf("allocated %d bytes for a file of %d: the file was held in memory", got, size)
	}
}

// SL-48: Builder.Finish populates per-job metrics and WriteMarkdown/WriteText render Per-Job Breakdown.
func TestSummarizeDirMultiJobShards(t *testing.T) {
	dir := t.TempDir()
	eventsDir := filepath.Join(dir, "events")
	if err := os.MkdirAll(eventsDir, 0o755); err != nil {
		t.Fatal(err)
	}

	t0 := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)
	writeShard := func(name string, evs []Event) {
		t.Helper()
		var buf bytes.Buffer
		for _, ev := range evs {
			b, err := json.Marshal(ev)
			if err != nil {
				t.Fatal(err)
			}
			buf.Write(b)
			buf.WriteByte('\n')
		}
		if err := os.WriteFile(filepath.Join(eventsDir, name), buf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// job-a: 1000ms run, 2 tasks (2 rewarded, 0 failed), 2 TTFI (100, 300), 1 Wake (40), 0 errors.
	// ops = 2 create + 2 ttfi + 1 wake + 2 task = 7 ops -> 7.00 ops/s.
	writeShard("job-a.jsonl", []Event{
		{Time: t0.Add(100 * time.Millisecond), RunID: "run-multi", Job: "job-a", Event: EventCreate, Env: "job-a--e0", Step: 1, DurMS: 80, OK: true},
		{Time: t0.Add(150 * time.Millisecond), RunID: "run-multi", Job: "job-a", Event: EventTTFI, Env: "job-a--e0", Step: 1, DurMS: 100, OK: true},
		{Time: t0.Add(200 * time.Millisecond), RunID: "run-multi", Job: "job-a", Event: EventCreate, Env: "job-a--e1", Step: 1, DurMS: 90, OK: true},
		{Time: t0.Add(250 * time.Millisecond), RunID: "run-multi", Job: "job-a", Event: EventTTFI, Env: "job-a--e1", Step: 1, DurMS: 300, OK: true},
		{Time: t0.Add(400 * time.Millisecond), RunID: "run-multi", Job: "job-a", Event: EventWake, Env: "job-a--e0", Step: 2, DurMS: 40, OK: true},
		{Time: t0.Add(500 * time.Millisecond), RunID: "run-multi", Job: "job-a", Event: EventTask, Env: "job-a--e0", Step: 1, DurMS: 200, OK: true, Reward: intp(1)},
		{Time: t0.Add(600 * time.Millisecond), RunID: "run-multi", Job: "job-a", Event: EventTask, Env: "job-a--e1", Step: 2, DurMS: 250, OK: true, Reward: intp(1)},
		{Time: t0.Add(700 * time.Millisecond), RunID: "run-multi", Job: "job-a", Event: EventBarrier, Step: 1, DurMS: 500, OK: true, Count: 1},
		{Time: t0.Add(1000 * time.Millisecond), RunID: "run-multi", Job: "job-a", Event: EventRun, Name: "steps", DurMS: 1000, OK: true},
	})

	// job-b: 2000ms run, 2 tasks (1 rewarded, 1 failed), 1 TTFI (500), 2 Wake (80, 120), 2 errors (1 create fail + 1 task fail).
	// ops = 2 create + 1 ttfi + 2 wake + 2 task = 7 ops -> 3.50 ops/s.
	writeShard("job-b.jsonl", []Event{
		{Time: t0.Add(150 * time.Millisecond), RunID: "run-multi", Job: "job-b", Event: EventCreate, Env: "job-b--e0", Step: 1, DurMS: 50, OK: false, Err: "quota exceeded"},
		{Time: t0.Add(250 * time.Millisecond), RunID: "run-multi", Job: "job-b", Event: EventCreate, Env: "job-b--e1", Step: 1, DurMS: 120, OK: true},
		{Time: t0.Add(300 * time.Millisecond), RunID: "run-multi", Job: "job-b", Event: EventTTFI, Env: "job-b--e1", Step: 1, DurMS: 500, OK: true},
		{Time: t0.Add(450 * time.Millisecond), RunID: "run-multi", Job: "job-b", Event: EventWake, Env: "job-b--e1", Step: 2, DurMS: 80, OK: true},
		{Time: t0.Add(550 * time.Millisecond), RunID: "run-multi", Job: "job-b", Event: EventWake, Env: "job-b--e1", Step: 2, DurMS: 120, OK: true},
		{Time: t0.Add(700 * time.Millisecond), RunID: "run-multi", Job: "job-b", Event: EventTask, Env: "job-b--e1", Step: 1, DurMS: 300, OK: true, Reward: intp(1)},
		{Time: t0.Add(900 * time.Millisecond), RunID: "run-multi", Job: "job-b", Event: EventTask, Env: "job-b--e0", Step: 1, DurMS: 400, OK: false, Err: "task timeout"},
		{Time: t0.Add(1000 * time.Millisecond), RunID: "run-multi", Job: "job-b", Event: EventBarrier, Step: 1, DurMS: 900, OK: true, Count: 2},
		{Time: t0.Add(2000 * time.Millisecond), RunID: "run-multi", Job: "job-b", Event: EventRun, Name: "steps", DurMS: 2000, OK: true},
	})

	rep, err := SummarizeDir(dir)
	if err != nil {
		t.Fatalf("SummarizeDir: %v", err)
	}

	// Verify aggregate cluster metrics.
	if rep.Tasks != 4 || rep.Rewarded != 3 || rep.Failed != 1 {
		t.Fatalf("aggregate tasks/rewarded/failed = %d/%d/%d, want 4/3/1", rep.Tasks, rep.Rewarded, rep.Failed)
	}
	if rep.RunMS != 2000 {
		t.Fatalf("aggregate RunMS = %v, want 2000", rep.RunMS)
	}
	ttfiStat, ok := rep.StatFor(EventTTFI, "")
	if !ok || ttfiStat.Count != 3 || ttfiStat.P50MS != 300 || ttfiStat.MaxMS != 500 {
		t.Fatalf("aggregate TTFI stat = %+v (ok=%v), want count=3 p50=300 max=500", ttfiStat, ok)
	}
	wakeStat, ok := rep.StatFor(EventWake, "")
	if !ok || wakeStat.Count != 3 || wakeStat.P50MS != 80 || wakeStat.MaxMS != 120 {
		t.Fatalf("aggregate Wake stat = %+v (ok=%v), want count=3 p50=80 max=120", wakeStat, ok)
	}
	if len(rep.Errors) != 2 {
		t.Fatalf("aggregate Errors = %+v, want 2 distinct errors", rep.Errors)
	}

	// Verify per-job metrics.
	if len(rep.Jobs) != 2 {
		t.Fatalf("len(rep.Jobs) = %d, want 2", len(rep.Jobs))
	}
	ja := rep.Jobs["job-a"]
	if ja.Tasks != 2 || ja.Rewarded != 2 || ja.Failed != 0 || ja.Steps != 2 {
		t.Fatalf("job-a summary = %+v, want tasks=2 rewarded=2 failed=0 steps=2", ja)
	}
	if ja.Metrics["ttfi_ms"].Count != 2 || ja.Metrics["ttfi_ms"].P50 != 100 || ja.Metrics["ttfi_ms"].Max != 300 {
		t.Fatalf("job-a ttfi_ms = %+v", ja.Metrics["ttfi_ms"])
	}
	if ja.Metrics["wake_ms"].Count != 1 || ja.Metrics["wake_ms"].P50 != 40 {
		t.Fatalf("job-a wake_ms = %+v", ja.Metrics["wake_ms"])
	}
	if ja.Metrics["ops_per_s"].P50 != 7.0 {
		t.Fatalf("job-a ops_per_s = %+v, want 7.0", ja.Metrics["ops_per_s"])
	}
	if ja.Metrics["error_count"].Sum != 0 {
		t.Fatalf("job-a error_count = %+v, want 0", ja.Metrics["error_count"])
	}

	jb := rep.Jobs["job-b"]
	if jb.Tasks != 2 || jb.Rewarded != 1 || jb.Failed != 1 || jb.Steps != 1 {
		t.Fatalf("job-b summary = %+v, want tasks=2 rewarded=1 failed=1 steps=1", jb)
	}
	if jb.Metrics["ttfi_ms"].Count != 1 || jb.Metrics["ttfi_ms"].P50 != 500 {
		t.Fatalf("job-b ttfi_ms = %+v", jb.Metrics["ttfi_ms"])
	}
	if jb.Metrics["wake_ms"].Count != 2 || jb.Metrics["wake_ms"].P50 != 80 || jb.Metrics["wake_ms"].Max != 120 {
		t.Fatalf("job-b wake_ms = %+v", jb.Metrics["wake_ms"])
	}
	if jb.Metrics["ops_per_s"].P50 != 3.5 {
		t.Fatalf("job-b ops_per_s = %+v, want 3.5", jb.Metrics["ops_per_s"])
	}
	if jb.Metrics["error_count"].Sum != 2 {
		t.Fatalf("job-b error_count = %+v, want 2", jb.Metrics["error_count"])
	}

	// Verify report.json and report.md output without breaking.
	jsonPath := filepath.Join(dir, "report.json")
	mdPath := filepath.Join(dir, "report.md")
	if err := WriteReportFiles(rep, jsonPath, mdPath, "", "", "", "", ""); err != nil {
		t.Fatalf("WriteReportFiles: %v", err)
	}
	mdBytes, err := os.ReadFile(mdPath)
	if err != nil {
		t.Fatal(err)
	}
	mdStr := string(mdBytes)
	for _, want := range []string{"## Per-Job Breakdown", "| job-a |", "| job-b |", "7.00", "3.50"} {
		if !strings.Contains(mdStr, want) {
			t.Fatalf("report.md missing %q:\n%s", want, mdStr)
		}
	}
	var textBuf bytes.Buffer
	rep.WriteText(&textBuf)
	if !strings.Contains(textBuf.String(), "job-a") || !strings.Contains(textBuf.String(), "job-b") {
		t.Fatalf("WriteText missing per-job rows:\n%s", textBuf.String())
	}
	reloaded, err := LoadOrSummarizeReport(jsonPath)
	if err != nil {
		t.Fatalf("LoadOrSummarizeReport(report.json): %v", err)
	}
	if len(reloaded.Jobs) != 2 || reloaded.Jobs["job-b"].Metrics["error_count"].Sum != 2 {
		t.Fatalf("reloaded report.json Jobs mismatch: %+v", reloaded.Jobs)
	}
}

// SL-52: Builder.Finish populates InterferenceSummary.Buckets ("1", "2", "3+") in report.json.
func TestInterferenceBuckets(t *testing.T) {
	base := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	b := NewBuilder()
	// job-a active [0s, 30s]
	// job-b active [10s, 30s]
	// job-c active [20s, 30s]
	events := []Event{
		// t=2s: only job-a active -> bucket "1"
		{Time: base.Add(2 * time.Second), Job: "job-a", Step: 1, Event: EventPhase, Name: "create", OK: true, DurMS: 100, SlotWaitMS: 5},
		// t=15s: job-a + job-b active -> bucket "2"
		{Time: base.Add(15 * time.Second), Job: "job-a", Step: 2, Event: EventPhase, Name: "create", OK: true, DurMS: 200, SlotWaitMS: 15},
		{Time: base.Add(15 * time.Second), Job: "job-b", Step: 1, Event: EventPhase, Name: "create", OK: true, DurMS: 250, SlotWaitMS: 20},
		// t=25s: job-a + job-b + job-c active -> bucket "3+"
		{Time: base.Add(25 * time.Second), Job: "job-a", Step: 3, Event: EventPhase, Name: "create", OK: true, DurMS: 400, SlotWaitMS: 50},
		{Time: base.Add(25 * time.Second), Job: "job-b", Step: 2, Event: EventPhase, Name: "create", OK: true, DurMS: 450, SlotWaitMS: 60},
		{Time: base.Add(25 * time.Second), Job: "job-c", Step: 1, Event: EventPhase, Name: "create", OK: true, DurMS: 500, SlotWaitMS: 70},
	}
	for _, ev := range events {
		b.Add(ev)
	}
	rep := b.Finish()
	if rep.Interference == nil {
		t.Fatalf("expected Interference summary, got nil")
	}
	for _, key := range []string{"1", "2", "3+"} {
		if _, ok := rep.Interference.Buckets[key]; !ok {
			t.Fatalf("missing interference bucket %q in %+v", key, rep.Interference.Buckets)
		}
	}
	if b1 := rep.Interference.Buckets["1"]; b1.CreateP50MS != 100 || b1.SlotWaitP50MS != 5 {
		t.Fatalf("bucket 1 mismatch: %+v", b1)
	}
	if b2 := rep.Interference.Buckets["2"]; b2.CreateP50MS < 200 || b2.CreateP50MS > 250 {
		t.Fatalf("bucket 2 mismatch: %+v", b2)
	}
	if b3 := rep.Interference.Buckets["3+"]; b3.CreateP50MS != 450 || b3.SlotWaitP50MS != 60 {
		t.Fatalf("bucket 3+ mismatch: %+v", b3)
	}
}
