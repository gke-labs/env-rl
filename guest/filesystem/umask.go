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
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// probeModeWithUmask determines the effective permission bits for requested
// under the current process umask without mutating process-wide umask state.
// It creates an empty O_EXCL probe file in dir at requested mode, reads its
// resulting permissions via f.Stat, and removes the probe before returning.
func probeModeWithUmask(dir string, requested os.FileMode) (os.FileMode, error) {
	perm := requested & 0o777
	var randBuf [8]byte
	for range 16 {
		if _, err := rand.Read(randBuf[:]); err != nil {
			return 0, fmt.Errorf("generate mode probe name: %w", err)
		}
		probePath := filepath.Join(dir, ".sha256-mode-"+hex.EncodeToString(randBuf[:]))
		f, err := os.OpenFile(probePath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
		if errors.Is(err, os.ErrExist) {
			continue
		}
		if err != nil {
			return 0, err
		}
		info, statErr := f.Stat()
		_ = f.Close()
		_ = os.Remove(probePath)
		if statErr != nil {
			return 0, statErr
		}
		return info.Mode().Perm(), nil
	}
	return 0, errors.New("exhausted retries creating mode probe file")
}
