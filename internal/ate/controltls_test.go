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

package ate

import (
	"flag"
	"path/filepath"
	"testing"

	"github.com/agent-substrate/env/internal/internaltest/testcerts"
)

// TestControlTLSConfig checks AE-16 and FS-20. Without -ateapi-ca-file it
// returns no configuration, so -skip-verify decides. With it, it returns a
// configuration that verifies. A missing file fails. An explicit
// -skip-verify=true next to it fails, and the default or an explicit false
// does not.
func TestControlTLSConfig(t *testing.T) {
	ca := testcerts.NewAuthority(t, "test servicedns")
	trust := testcerts.WriteFile(t, t.TempDir(), "trust-bundle.pem", ca.PEM)
	newFlags := func(args ...string) *flag.FlagSet {
		fs := flag.NewFlagSet("ate-env-api", flag.ContinueOnError)
		fs.Bool("skip-verify", true, "")
		if err := fs.Parse(args); err != nil {
			t.Fatal(err)
		}
		return fs
	}
	if cfg, err := ControlTLSConfig(newFlags(), "", DefaultControlServerName); cfg != nil || err != nil {
		t.Errorf("no CA file: %v, %v, want nil, nil", cfg, err)
	}
	for _, args := range [][]string{nil, {"-skip-verify=false"}} {
		cfg, err := ControlTLSConfig(newFlags(args...), trust, DefaultControlServerName)
		if err != nil || cfg == nil || cfg.ServerName != DefaultControlServerName || cfg.VerifyConnection == nil {
			t.Errorf("%v with a CA file: %+v, %v, want a verifying configuration for %s", args, cfg, err, DefaultControlServerName)
		}
	}
	if _, err := ControlTLSConfig(newFlags("-skip-verify=true"), trust, DefaultControlServerName); err == nil {
		t.Error("explicit -skip-verify=true with a CA file: want an error")
	}
	if _, err := ControlTLSConfig(newFlags(), filepath.Join(t.TempDir(), "missing.pem"), DefaultControlServerName); err == nil {
		t.Error("missing CA file: want an error")
	}
}
