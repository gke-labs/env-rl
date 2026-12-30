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

//go:build linux

package filesystem

import "os"

// applyProcessUmask masks requested with the current process umask without
// mutating process-wide umask state. On Linux it reads Umask from
// /proc/self/status and falls back to an empty O_EXCL same-directory probe
// (confined through root when non-nil) if /proc/self/status is unavailable or
// omits Umask.
func applyProcessUmask(root *os.Root, dir string, requested os.FileMode) (os.FileMode, error) {
	perm := requested & 0o777
	if data, err := os.ReadFile("/proc/self/status"); err == nil {
		if mask, ok := parseProcStatusUmask(data); ok {
			return perm &^ mask, nil
		}
	}
	return probeModeWithUmask(root, dir, perm)
}
