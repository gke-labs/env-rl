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
	"crypto/tls"
	"flag"
	"fmt"

	"github.com/agent-substrate/env/internal/routertls"
)

// DefaultControlServerName is the name on the serving certificate of
// Substrate's ate-api-server (docs/guides/authentication.md in Substrate).
// The servicedns signer puts only <svc>.<ns>.svc names on it, so it differs
// from the host of DefaultControlAddr.
const DefaultControlServerName = "api.ate-system.svc"

// ControlTLSConfig returns the TLS configuration for Options.TLSConfig that
// verifies the control plane's certificate against caFile for serverName,
// or nil without caFile (the connection then follows the skipFlag flag of
// fs, -skip-verify in ate-env-api). skipFlag set explicitly to true next to
// caFile is an error: the two contradict each other.
func ControlTLSConfig(fs *flag.FlagSet, skipFlag, caFile, serverName string) (*tls.Config, error) {
	if caFile == "" {
		return nil, nil
	}
	skip := false
	fs.Visit(func(f *flag.Flag) { skip = skip || (f.Name == skipFlag && f.Value.String() == "true") })
	if skip {
		return nil, fmt.Errorf("-%s=true contradicts -ateapi-ca-file; drop one", skipFlag)
	}
	return routertls.ServerTrustConfig(caFile, serverName, "the control plane")
}
