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
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// zombieLeaderEnv makes the test binary exit only its thread-group leader in
// init while a second OS thread stays asleep, so a test can observe a real
// process whose /proc/<pid>/stat reports Z with a live thread in task/.
const zombieLeaderEnv = "ATE_ENV_GUEST_TEST_ZOMBIE_LEADER"

func init() {
	if os.Getenv(zombieLeaderEnv) != "1" {
		return
	}
	// Go runs init on the main goroutine, locked to the initial OS thread.
	runtime.LockOSThread()
	if syscall.Gettid() != os.Getpid() {
		fmt.Fprintf(os.Stderr, "init tid %d != pid %d\n", syscall.Gettid(), os.Getpid())
		os.Exit(2)
	}
	ready := make(chan struct{})
	go func() {
		runtime.LockOSThread()
		close(ready)
		ts := syscall.Timespec{Sec: 60}
		for {
			if err := syscall.Nanosleep(&ts, &ts); err != syscall.EINTR {
				os.Exit(0)
			}
		}
	}()
	<-ready
	// Exit only this thread, leaving the worker thread alive. Syscall notifies
	// the Go runtime first so the scheduler can reclaim this thread's P.
	_, _, _ = syscall.Syscall(syscall.SYS_EXIT, 0, 0, 0)
	os.Exit(3)
}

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

// A zombie thread-group leader does not hide a worker thread that still runs
// in the same process (#320, #336).
func TestGroupAliveSeesLiveThreadBehindZombieLeader(t *testing.T) {
	var stderr bytes.Buffer
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), zombieLeaderEnv+"=1")
	cmd.Stderr = &stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	pid := cmd.Process.Pid
	reaped := false
	var waitErr error
	waitChild := func() error {
		if reaped {
			return waitErr
		}
		reaped = true
		_ = syscall.Kill(-pid, syscall.SIGKILL)
		waitErr = cmd.Wait()
		return waitErr
	}
	defer func() { _ = waitChild() }()
	waitProcState(t, pid, 'Z')

	alive, err := groupAlive(pid)
	if err != nil || !alive {
		_ = waitChild()
		t.Fatalf("groupAlive = %v, %v for a zombie leader with a live thread, want true (stderr: %s)", alive, err, stderr.String())
	}

	var lines []string
	start := time.Now()
	stopGroup("zleader", pid, sidecarStopGrace, func(format string, args ...any) {
		lines = append(lines, fmt.Sprintf(format, args...))
	})
	if took := time.Since(start); took >= sidecarStopGrace-time.Second {
		t.Errorf("stopGroup took %s on a zombie-leader process, want under %s", took, sidecarStopGrace-time.Second)
	}
	joined := strings.Join(lines, "\n")
	if !strings.Contains(joined, "SIGTERM to process group") || !strings.Contains(joined, "exited after SIGTERM") {
		t.Errorf("stopGroup logged %q, want SIGTERM and exited after SIGTERM", lines)
	}
	if strings.Contains(joined, "already exited") || strings.Contains(joined, "SIGKILL") {
		t.Errorf("stopGroup logged %q, want neither already exited nor SIGKILL", lines)
	}
	if alive, err := groupAlive(pid); err != nil || alive {
		t.Errorf("groupAlive after stopGroup = %v, %v, want false, nil", alive, err)
	}
	err = waitChild()
	if ws, ok := cmd.ProcessState.Sys().(syscall.WaitStatus); !ok || ws.Signal() != syscall.SIGTERM {
		t.Errorf("child exit = %v (state %v), want killed by SIGTERM", err, cmd.ProcessState)
	}
	if t.Failed() {
		t.Logf("child stderr: %s", stderr.String())
	}
}

func TestGroupHasLiveMemberInTasks(t *testing.T) {
	// Keep one real unreaped zombie group so the members == 0 fallback has a
	// pgid that signal 0 still reaches.
	cmd := exec.Command("/bin/sh", "-c", "exit 0")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	pgid := cmd.Process.Pid
	defer cmd.Wait()
	waitProcState(t, pgid, 'Z')

	writeFile := func(t *testing.T, root, rel, content string) {
		t.Helper()
		full := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	statLine := func(tid int, state byte, grp int) string {
		return fmt.Sprintf("%d (worker) %c 1 %d %d 0 -1 0\n", tid, state, grp, grp)
	}

	cases := []struct {
		name      string
		files     map[string]string
		wantAlive bool
		wantErr   string
	}{
		{
			name: "zombie leader with live task",
			files: map[string]string{
				"100/stat":          statLine(100, 'Z', pgid),
				"100/task/100/stat": statLine(100, 'Z', pgid),
				"100/task/101/stat": statLine(101, 'S', pgid),
			},
			wantAlive: true,
		},
		{
			name: "zombie leader with only dead tasks and ignored entries",
			files: map[string]string{
				"self/stat":           "not a pid",
				"0/stat":              "not a pid",
				"-1/stat":             "not a pid",
				"100/stat":            statLine(100, 'Z', pgid),
				"100/task/note":       "not a tid",
				"100/task/0/stat":     "not a tid",
				"100/task/-1/stat":    "not a tid",
				"100/task/100/stat":   statLine(100, 'Z', pgid),
				"100/task/101/stat":   statLine(101, 'X', pgid),
				"100/task/102/stat":   statLine(102, 'x', pgid),
				"100/task/103/stat":   statLine(103, 'R', pgid+1),
				"100/task/104/unused": "stat vanished mid-scan",
			},
			wantAlive: false,
		},
		{
			name: "zombie leader replaced by execve in task entry",
			files: map[string]string{
				"100/stat":          statLine(100, 'Z', pgid),
				"100/task/100/stat": statLine(100, 'R', pgid),
			},
			wantAlive: true,
		},
		{
			name: "missing task directory falls back to signal 0",
			files: map[string]string{
				"100/stat": statLine(100, 'Z', pgid),
			},
			wantAlive: true,
		},
		{
			name: "all-vanished task directory falls back to signal 0",
			files: map[string]string{
				"100/stat":            statLine(100, 'Z', pgid),
				"100/task/100/unused": "stat vanished mid-scan",
			},
			wantAlive: true,
		},
		{
			name: "unreadable process stat fails alive",
			files: map[string]string{
				"100/stat/nested": "stat is a directory",
			},
			wantAlive: true,
			wantErr:   "100/stat",
		},
		{
			name: "unreadable task directory fails alive",
			files: map[string]string{
				"100/stat": statLine(100, 'Z', pgid),
				"100/task": "not a directory",
			},
			wantAlive: true,
			wantErr:   "100/task",
		},
		{
			name: "malformed task stat fails alive",
			files: map[string]string{
				"100/stat":          statLine(100, 'Z', pgid),
				"100/task/100/stat": statLine(100, 'Z', pgid),
				"100/task/101/stat": "101 broken",
			},
			wantAlive: true,
			wantErr:   "100/task/101/stat",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			for rel, content := range tc.files {
				writeFile(t, root, rel, content)
			}
			alive, err := groupHasLiveMemberIn(root, pgid, syscall.Getpgid)
			if alive != tc.wantAlive {
				t.Errorf("alive = %v, want %v (err: %v)", alive, tc.wantAlive, err)
			}
			if tc.wantErr == "" {
				if err != nil {
					t.Errorf("unexpected error: %v", err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("err = %v, want error containing %q", err, tc.wantErr)
			}
		})
	}
}

// An unreadable PID outside the target group (for example another user's
// process under hidepid=1) is skipped, so a zombie-only group still reports
// dead. An unreadable PID in the target group still fails alive, and an
// unreadable group's own entry falls back to signal 0 only when getpgid shows
// it is gone or outside the group.
func TestGroupHasLiveMemberInSkipsUnreadablePids(t *testing.T) {
	cmd := exec.Command("/bin/sh", "-c", "exit 0")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	pgid := cmd.Process.Pid
	defer cmd.Wait()
	waitProcState(t, pgid, 'Z')

	root := t.TempDir()
	writeStat := func(rel, content string, mode os.FileMode) {
		t.Helper()
		full := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), mode); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(full, mode); err != nil {
			t.Fatal(err)
		}
	}
	statLine := func(tid int, state byte, grp int) string {
		return fmt.Sprintf("%d (worker) %c 1 %d %d 0 -1 0\n", tid, state, grp, grp)
	}
	pid := strconv.Itoa(pgid)
	ownStat := filepath.Join(pid, "stat")
	writeStat(ownStat, statLine(pgid, 'Z', pgid), 0o644)
	writeStat(filepath.Join(pid, "task", pid, "stat"), statLine(pgid, 'Z', pgid), 0o644)
	foreignPID := os.Getpid()
	foreignStat := filepath.Join(strconv.Itoa(foreignPID), "stat")
	writeStat(foreignStat, fmt.Sprintf("%d (other) S 1 1 1\n", foreignPID), 0o000)
	if _, err := os.ReadFile(filepath.Join(root, foreignStat)); !errors.Is(err, os.ErrPermission) {
		t.Skipf("cannot make a stat file unreadable here: %v", err)
	}

	alive, err := groupHasLiveMemberIn(root, pgid, syscall.Getpgid)
	if err != nil || alive {
		t.Fatalf("groupHasLiveMemberIn = alive %v, err %v; want false, nil", alive, err)
	}

	cases := []struct {
		name      string
		getpgid   func(int) (int, error)
		wantAlive bool
		wantErr   bool
	}{
		{
			name:      "unreadable member of target group fails alive",
			getpgid:   func(int) (int, error) { return pgid, nil },
			wantAlive: true,
			wantErr:   true,
		},
		{
			name:      "getpgid permission error fails alive",
			getpgid:   func(int) (int, error) { return 0, syscall.EPERM },
			wantAlive: true,
			wantErr:   true,
		},
		{
			name:    "getpgid ESRCH skips gone process",
			getpgid: func(int) (int, error) { return 0, syscall.ESRCH },
		},
		{
			name:    "getpgid other group skips process",
			getpgid: func(int) (int, error) { return pgid + 1, nil },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			alive, err := groupHasLiveMemberIn(root, pgid, tc.getpgid)
			if alive != tc.wantAlive {
				t.Errorf("alive = %v, want %v (err: %v)", alive, tc.wantAlive, err)
			}
			if tc.wantErr {
				if !errors.Is(err, os.ErrPermission) {
					t.Errorf("err = %v, want os.ErrPermission", err)
				}
			} else if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
		})
	}

	if err := os.Chmod(filepath.Join(root, ownStat), 0o000); err != nil {
		t.Fatal(err)
	}
	alive, err = groupHasLiveMemberIn(root, pgid, syscall.Getpgid)
	if !alive || !errors.Is(err, os.ErrPermission) {
		t.Fatalf("groupHasLiveMemberIn with hidden own group = alive %v, err %v; want true, os.ErrPermission", alive, err)
	}
}

// stopGroup returns before grace when SIGTERM turns a live member into an
// unreaped zombie (#320, #336).
func TestStopGroupReturnsWhenSigtermLeavesZombie(t *testing.T) {
	cmd := exec.Command("/bin/sh", "-c", "exec sleep 60")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	pid := cmd.Process.Pid
	defer cmd.Wait()
	defer syscall.Kill(-pid, syscall.SIGKILL)
	waitProcState(t, pid, 'S')

	var lines []string
	start := time.Now()
	stopGroup("sleep", pid, sidecarStopGrace, func(format string, args ...any) {
		lines = append(lines, fmt.Sprintf(format, args...))
	})
	if took := time.Since(start); took >= sidecarStopGrace-time.Second {
		t.Errorf("stopGroup took %s, want under %s", took, sidecarStopGrace-time.Second)
	}
	joined := strings.Join(lines, "\n")
	if !strings.Contains(joined, "SIGTERM to process group") || !strings.Contains(joined, "exited after SIGTERM") {
		t.Errorf("stopGroup logged %q, want SIGTERM and exited after SIGTERM", lines)
	}
	if strings.Contains(joined, "SIGKILL") {
		t.Errorf("stopGroup logged %q, want no SIGKILL", lines)
	}
	if err := syscall.Kill(-pid, 0); err != nil {
		t.Errorf("kill(-%d, 0) = %v, want unreaped zombie group to stay reachable", pid, err)
	}
	stat, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		t.Fatalf("reading /proc/%d/stat: %v", pid, err)
	}
	if state, _, err := parseProcStat(stat); err != nil || state != 'Z' {
		t.Errorf("state after stopGroup = %c (%v), want Z", state, err)
	}
}

// stopGroup logs a failed member scan once across repeated polls and treats
// the group as alive until grace ends (#320, #336).
func TestStopGroupLogsScanErrorOnce(t *testing.T) {
	cmd := exec.Command("/bin/sh", "-c", "exit 0")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	pid := cmd.Process.Pid
	defer cmd.Wait()
	waitProcState(t, pid, 'Z')

	missing := filepath.Join(t.TempDir(), "no-proc")
	calls := 0
	check := func(pgid int) (bool, error) {
		calls++
		return groupHasLiveMemberIn(missing, pgid, syscall.Getpgid)
	}
	var lines []string
	stopGroupWith("sh", pid, 80*time.Millisecond, check, func(format string, args ...any) {
		lines = append(lines, fmt.Sprintf(format, args...))
	})
	if calls < 2 {
		t.Fatalf("check called %d times, want at least 2", calls)
	}
	scanErrs := 0
	for _, line := range lines {
		if strings.Contains(line, "cannot read the members of process group") {
			scanErrs++
			if !strings.Contains(line, missing) {
				t.Errorf("scan error line %q does not name %q", line, missing)
			}
		}
	}
	if scanErrs != 1 {
		t.Errorf("logged %d scan errors across %d calls, want 1; lines: %q", scanErrs, calls, lines)
	}
	joined := strings.Join(lines, "\n")
	if !strings.Contains(joined, "SIGTERM to process group") || !strings.Contains(joined, "SIGKILL") {
		t.Errorf("stopGroup logged %q, want SIGTERM and SIGKILL after grace", lines)
	}
}
