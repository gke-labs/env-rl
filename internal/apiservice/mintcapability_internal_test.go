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

package apiservice

import (
	"context"
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/portproxy"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"google.golang.org/grpc/metadata"
)

// TestCA78MintBindsBearerOfTheCall checks CA-78 in the handler: a token:
// capability is bound to the bearer token in the call's metadata, the one
// the Authenticator checked. The server here holds no token file, thus the
// handler cannot read one. mtls: and oidc: capabilities carry an empty
// binding.
func TestCA78MintBindsBearerOfTheCall(t *testing.T) {
	dir := t.TempDir()
	keyPath := filepath.Join(dir, "keys.yaml")
	key := portproxy.CapabilityKey{ID: "k1", Secret: []byte(strings.Repeat("k", 32))}
	if err := os.WriteFile(keyPath, []byte("keys:\n  - id: k1\n    secret: "+base64.StdEncoding.EncodeToString(key.Secret)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	keys, err := NewPortCapabilityKeysFromFile(keyPath, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	s := New(nil, "", "")
	s.Info.PortProxy = true
	s.PortCapabilityKeys = keys
	for principal, call := range map[string]string{
		PrincipalStaticToken:              "token-the-call-sent",
		"token:alice":                     "alice-token-the-call-sent",
		"mtls:spiffe://cluster.local/a/b": "",
		"oidc:cluster:sub":                "",
	} {
		ctx := context.WithValue(context.Background(), principalKey{}, principal)
		var binding string
		if call != "" {
			ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", "Bearer "+call))
			binding = portproxy.TokenBinding(call)
		}
		resp, err := s.MintPortCapability(ctx, &ateenvv1alpha.MintPortCapabilityRequest{Id: "env1", Port: 8000})
		if err != nil {
			t.Fatalf("%s: %v", principal, err)
		}
		want := portproxy.CapabilityV2(key, principal, binding, "ate-env", "env1", 8000, resp.GetExpireTime().AsTime())
		if resp.GetCapability() != want {
			t.Errorf("%s: capability %q, want %q (bound to %q)", principal, resp.GetCapability(), want, binding)
		}
		got, err := portproxy.VerifyCapabilityV2([]portproxy.CapabilityKey{key}, resp.GetCapability(), "ate-env", "env1", 8000, time.Now(),
			func(string) (string, error) { return binding, nil })
		if err != nil || got != principal {
			t.Errorf("%s: verifies as %q, %v", principal, got, err)
		}
	}
}
