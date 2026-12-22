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
// A member that disappears during the scan is not alive. When /proc cannot be
// read, or shows no member of a group that signal 0 still reaches, the result
// is true: the scan must not report a group dead that may be alive.
func groupHasLiveMember(pgid int) (bool, error) {
	dir, err := os.Open("/proc")
	if err != nil {
		return true, err
	}
	names, err := dir.Readdirnames(-1)
	dir.Close()
	if err != nil {
		return true, err
	}
	members := 0
	for _, name := range names {
		if _, err := strconv.Atoi(name); err != nil {
			continue // not a process directory
		}
		stat, err := os.ReadFile("/proc/" + name + "/stat")
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ESRCH) {
			continue // exited during the scan
		}
		if err != nil {
			return true, err
		}
		state, pgrp, err := parseProcStat(stat)
		if err != nil {
			return true, fmt.Errorf("/proc/%s/stat: %w", name, err)
		}
		if pgrp != pgid {
			continue
		}
		members++
		if state != 'Z' && state != 'X' && state != 'x' {
			return true, nil
		}
	}
	if members == 0 {
		// The last member was reaped during the scan, or this /proc does not
		// show the group (hidepid, another PID namespace). Signal 0 decides.
		return !errors.Is(syscall.Kill(-pgid, 0), syscall.ESRCH), nil
	}
	return false, nil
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
