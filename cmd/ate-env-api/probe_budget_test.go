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
	"testing"
	"time"

	"github.com/gke-labs/env-rl/internal/apiservice"
)

// TestAE46CheckProbeRunningBudget checks AE-46: -probe-running-budget defaults
// to apiservice.DefaultProbeRunningBudget (3 s) and rejects <= 0 durations.
func TestAE46CheckProbeRunningBudget(t *testing.T) {
	if apiservice.DefaultProbeRunningBudget != 3*time.Second {
		t.Fatalf("DefaultProbeRunningBudget = %s, want 3s", apiservice.DefaultProbeRunningBudget)
	}
	for _, tc := range []struct {
		name    string
		budget  time.Duration
		wantErr bool
	}{
		{name: "default 3s", budget: apiservice.DefaultProbeRunningBudget, wantErr: false},
		{name: "fast-fail 150ms", budget: 150 * time.Millisecond, wantErr: false},
		{name: "zero rejected", budget: 0, wantErr: true},
		{name: "negative rejected", budget: -1 * time.Second, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkProbeRunningBudget(tc.budget)
			if (err != nil) != tc.wantErr {
				t.Errorf("checkProbeRunningBudget(%s) error = %v, wantErr %v", tc.budget, err, tc.wantErr)
			}
		})
	}
}
