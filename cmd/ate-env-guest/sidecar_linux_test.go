//go:build linux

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
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestParseProcStat(t *testing.T) {
	for _, tc := range []struct {
		name, stat string
		state      byte
		pgrp       int
		wantErr    bool
	}{
		{name: "plain", stat: "42 (sleep) S 1 40 40 0 -1 4194304", state: 'S', pgrp: 40},
		{name: "zombie", stat: "42 (sleep) Z 1 40 40 0 -1 4227084", state: 'Z', pgrp: 40},
		{name: "space and parentheses in comm", stat: "42 (a) R 7 (b) Z 1 40 40 0 -1", state: 'Z', pgrp: 40},
		{name: "no parenthesis", stat: "42 sleep S 1 40", wantErr: true},
		{name: "too short", stat: "42 (sleep) S 1", wantErr: true},
		{name: "pgrp not a number", stat: "42 (sleep) S 1 x 40", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state, pgrp, err := parseProcStat([]byte(tc.stat))
			if tc.wantErr {
				if err == nil {
					t.Fatalf("parseProcStat(%q) = %c, %d, want an error", tc.stat, state, pgrp)
				}
				return
			}
			if err != nil || state != tc.state || pgrp != tc.pgrp {
				t.Fatalf("parseProcStat(%q) = %c, %d, %v, want %c, %d", tc.stat, state, pgrp, err, tc.state, tc.pgrp)
			}
		})
	}
}

// waitProcState waits until /proc/<pid>/stat shows state.
func waitProcState(t *testing.T, pid int, state byte) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		stat, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
		if err != nil {
			t.Fatalf("reading the state of %d: %v", pid, err)
		}
		got, _, err := parseProcStat(stat)
		if err != nil {
			t.Fatalf("parsing the state of %d: %v", pid, err)
		}
		if got == state {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("process %d is in state %c, want %c", pid, got, state)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A group whose only member is a zombie is not alive, although signal 0 still
// reaches it (#320). The test process does not reap the child until the end,
// which is what PID 1 does to an orphan in a container without an init.
func TestGroupAliveIgnoresZombies(t *testing.T) {
	cmd := exec.Command("/bin/sh", "-c", "exit 0")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	pid := cmd.Process.Pid
	defer cmd.Wait()
	waitProcState(t, pid, 'Z')

	if err := syscall.Kill(-pid, 0); err != nil {
		t.Fatalf("kill(-%d, 0) = %v, want it to reach the zombie group", pid, err)
	}
	alive, err := groupAlive(pid)
	if err != nil || alive {
		t.Fatalf("groupAlive = %v, %v for a group that holds only a zombie, want false", alive, err)
	}

	// stopGroup returns at once and sends no signal.
	var lines []string
	start := time.Now()
	stopGroup("sh", pid, sidecarStopGrace, func(format string, _ ...any) { lines = append(lines, format) })
	if took := time.Since(start); took > time.Second {
		t.Errorf("stopGroup took %s on a zombie group", took)
	}
	if len(lines) != 1 || !strings.Contains(lines[0], "already exited") {
		t.Errorf("stopGroup logged %q, want only the already-exited line", lines)
	}
}

// A zombie leader does not hide a member that still runs.
func TestGroupAliveSeesLiveMemberBehindZombieLeader(t *testing.T) {
	cmd := exec.Command("/bin/sh", "-c", "sleep 60 & exit 0")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	pid := cmd.Process.Pid
	defer cmd.Wait()
	defer syscall.Kill(-pid, syscall.SIGKILL)
	waitProcState(t, pid, 'Z')

	alive, err := groupAlive(pid)
	if err != nil || !alive {
		t.Fatalf("groupAlive = %v, %v for a group with a running sleep, want true", alive, err)
	}
}
