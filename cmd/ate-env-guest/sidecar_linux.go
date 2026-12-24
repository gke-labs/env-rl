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
	"path/filepath"
	"strconv"
	"syscall"
)

// groupHasLiveMember reports whether the process group pgid has a member that
// is not a zombie. The caller has just reached the group with signal 0.
//
// kill(-pgid, 0) also succeeds when every member left is a zombie. That
// happens when the guest is not PID 1 and PID 1 does not reap: an orphaned
// descendant of a sidecar is reparented to PID 1 and stays a zombie in the
// group. Such a group holds no pipe, port or lock, and no signal changes it.
//
// A thread-group leader whose main thread exited (for example with
// pthread_exit) reports state Z while other threads in the process still run,
// so a dead leader also has its /proc/<pid>/task entries scanned. A member or
// task that disappears during the scan is treated as gone. An unreadable
// process (for example another user's process under hidepid=1) is skipped only
// when getpgid shows it is gone or in another process group; an unreadable
// member of pgid fails alive. When /proc cannot be read, or shows no confirmed
// member of a group that signal 0 still reaches, the result is true: the scan
// must not report a group dead that may be alive.
func groupHasLiveMember(pgid int) (bool, error) {
	return groupHasLiveMemberIn("/proc", pgid, syscall.Getpgid)
}

func groupHasLiveMemberIn(procRoot string, pgid int, getpgid func(int) (int, error)) (bool, error) {
	names, err := readDirNames(procRoot)
	if err != nil {
		return true, err
	}
	members := 0
	for _, name := range names {
		pid, err := strconv.Atoi(name)
		if err != nil || pid <= 0 {
			continue // not a process directory
		}
		procDir := filepath.Join(procRoot, name)
		state, pgrp, ok, err := readProcStat(filepath.Join(procDir, "stat"))
		if errors.Is(err, os.ErrPermission) {
			// Linux hidepid=1 returns EPERM and chmod or an LSM can return
			// EACCES, so os.ErrPermission must cover both. getpgid ignores
			// hidepid and PR_SET_DUMPABLE, so skip only a PID that is gone or
			// provably outside pgid.
			gotPgid, pgidErr := getpgid(pid)
			if isProcGone(pgidErr) {
				continue
			}
			if pgidErr != nil || gotPgid == pgid {
				return true, err
			}
			continue
		}
		if err != nil {
			return true, err
		}
		if !ok || pgrp != pgid {
			continue
		}
		if !isDeadProcState(state) {
			return true, nil
		}
		live, seen, err := procHasLiveTask(filepath.Join(procDir, "task"), name, pgid)
		if err != nil {
			return true, err
		}
		if live {
			return true, nil
		}
		if seen {
			members++
		}
	}
	if members == 0 {
		// The last member was reaped during the scan, or this /proc does not
		// show the group (hidepid, another PID namespace). Signal 0 decides.
		return !errors.Is(syscall.Kill(-pgid, 0), syscall.ESRCH), nil
	}
	return false, nil
}

// procHasLiveTask scans a process's /proc/<pid>/task directory for any thread
// in pgid that is still alive. It reads the leader's task entry after the
// other tasks, in case another thread called execve and replaced the leader
// during the scan. seen reports whether at least one task in pgid was read, so
// a process reaped mid-scan does not count as a confirmed zombie.
func procHasLiveTask(taskDir, leader string, pgid int) (live, seen bool, err error) {
	names, err := readDirNames(taskDir)
	if isProcGone(err) {
		return false, false, nil // reaped during the scan
	}
	if err != nil {
		return true, false, err
	}
	check := func(name string) (bool, error) {
		state, pgrp, ok, err := readProcStat(filepath.Join(taskDir, name, "stat"))
		if err != nil {
			return true, err
		}
		if !ok || pgrp != pgid {
			return false, nil
		}
		seen = true
		return !isDeadProcState(state), nil
	}
	for _, name := range names {
		if name == leader {
			continue // read last to catch a non-leader execve replacing it
		}
		if tid, err := strconv.Atoi(name); err != nil || tid <= 0 {
			continue // not a task directory
		}
		if live, err := check(name); live || err != nil {
			return live, seen, err
		}
	}
	live, err = check(leader)
	return live, seen, err
}

func readDirNames(path string) ([]string, error) {
	dir, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	names, err := dir.Readdirnames(-1)
	dir.Close()
	return names, err
}

func readProcStat(path string) (state byte, pgrp int, ok bool, err error) {
	stat, err := os.ReadFile(path)
	if isProcGone(err) {
		return 0, 0, false, nil // exited during the scan
	}
	if err != nil {
		return 0, 0, false, err
	}
	state, pgrp, err = parseProcStat(stat)
	if err != nil {
		return 0, 0, false, fmt.Errorf("%s: %w", path, err)
	}
	return state, pgrp, true, nil
}

func isProcGone(err error) bool {
	return errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ESRCH)
}

func isDeadProcState(state byte) bool {
	return state == 'Z' || state == 'X' || state == 'x'
}

// parseProcStat returns the state and the process group of a /proc/<pid>/stat
// line: "pid (comm) state ppid pgrp ...". The comm field can hold spaces and
// parentheses, so the fields are counted from the last ')'.
func parseProcStat(stat []byte) (state byte, pgrp int, err error) {
	end := bytes.LastIndexByte(stat, ')')
	if end < 0 {
		return 0, 0, errors.New("no ')' after the command name")
	}
	fields := bytes.Fields(stat[end+1:])
	if len(fields) < 3 || len(fields[0]) != 1 {
		return 0, 0, errors.New("no state, ppid and pgrp after the command name")
	}
	pgrp, err = strconv.Atoi(string(fields[2]))
	if err != nil {
		return 0, 0, fmt.Errorf("pgrp: %w", err)
	}
	return fields[0][0], pgrp, nil
}
