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

package filesystem

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strconv"
)

// parseProcStatusUmask extracts the octal Umask field from Linux
// /proc/self/status content. It returns (0, false) when the line is missing or
// malformed.
func parseProcStatusUmask(data []byte) (os.FileMode, bool) {
	for line := range bytes.SplitSeq(data, []byte{'\n'}) {
		if val, ok := bytes.CutPrefix(line, []byte("Umask:")); ok {
			if n, err := strconv.ParseUint(string(bytes.TrimSpace(val)), 8, 32); err == nil {
				return os.FileMode(n) & 0o777, true
			}
			return 0, false
		}
	}
	return 0, false
}

// probeModeWithUmask determines the effective permission bits for requested
// under the current process umask without mutating process-wide umask state.
// It creates and removes the empty O_EXCL probe file through dir, a handle on
// the directory, so a swap of a path component for a symlink neither
// redirects nor blocks them. applyProcessUmask calls it off Linux and when
// /proc/self/status omits Umask (for example on gVisor).
func probeModeWithUmask(dir *os.Root, requested os.FileMode) (os.FileMode, error) {
	perm := requested & 0o777
	var randBuf [8]byte
	for range 16 {
		if _, err := rand.Read(randBuf[:]); err != nil {
			return 0, fmt.Errorf("generate mode probe name: %w", err)
		}
		probeName := ".sha256-mode-" + hex.EncodeToString(randBuf[:])
		f, err := dir.OpenFile(probeName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
		if errors.Is(err, os.ErrExist) {
			continue
		}
		if err != nil {
			return 0, err
		}
		info, statErr := f.Stat()
		_ = f.Close()
		_ = dir.Remove(probeName)
		if statErr != nil {
			return 0, statErr
		}
		return info.Mode().Perm(), nil
	}
	return 0, errors.New("exhausted retries creating mode probe file")
}
