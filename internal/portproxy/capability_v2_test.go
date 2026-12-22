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

package portproxy_test

import (
	"encoding/base64"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/portproxy"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"pgregory.net/rapid"
)

// v2Principal is the principal of the v2 capabilities of these tests.
const v2Principal = "mtls:spiffe://cluster.local/ns/rl/sa/trainer"

// v2Key is the key that signs the v2 capabilities of these tests.
var v2Key = portproxy.CapabilityKey{ID: "k1", Secret: []byte(strings.Repeat("k", 32))}

// noBinding is a token binding callback for a principal without a token.
func noBinding(string) (string, error) { return "", nil }

// v2Authenticator returns an Authenticator with the static token "s3cret",
// client certificates, and a key file that holds v2Key.
func v2Authenticator(t *testing.T) *apiservice.Authenticator {
	t.Helper()
	path := filepath.Join(t.TempDir(), "keys.yaml")
	data := "keys:\n  - id: " + v2Key.ID + "\n    secret: " + base64.StdEncoding.EncodeToString(v2Key.Secret) + "\n"
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	keys, err := apiservice.NewPortCapabilityKeysFromFile(path, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	token, err := apiservice.NewBearerAuth("s3cret")
	if err != nil {
		t.Fatal(err)
	}
	return apiservice.NewAuthenticator(token, nil, true, nil, keys)
}

// TestCapabilityV2Vector pins the v2 MAC input of the plan, computed
// independently with Python's hmac, for a principal without a token and for
// token:static with the binding of "s3cret".
func TestCapabilityV2Vector(t *testing.T) {
	exp := time.Unix(1700000000, 0)
	if got := portproxy.TokenBinding("s3cret"); got != "1ec1c26b50d5d3c58d9583181af8076655fe00756bf7285940ba3670f99fcba0" {
		t.Errorf("TokenBinding = %q", got)
	}
	for principal, want := range map[string]string{
		v2Principal:    "v2.1700000000.k1.bXRsczpzcGlmZmU6Ly9jbHVzdGVyLmxvY2FsL25zL3JsL3NhL3RyYWluZXI.2a1f8687e3e69cffd1d2e38e4b3e3fcd21cedaead8e20941efaa7387721409ee",
		"token:static": "v2.1700000000.k1.dG9rZW46c3RhdGlj.4ae7a4d06f36420b6031661c65d6ebf1d16a0e46b278bfbaf391ee88a64d54cc",
	} {
		binding := ""
		if principal == "token:static" {
			binding = portproxy.TokenBinding("s3cret")
		}
		if got := portproxy.CapabilityV2(v2Key, principal, binding, "ate-env", "env1", 8000, exp); got != want {
			t.Errorf("CapabilityV2(%s) = %q, want %q", principal, got, want)
		}
	}
}

// TestCA64V2Refusals checks CA-64: a v2 capability is refused for another
// target, after its expiry, more than seven days ahead, with a changed key
// id, principal or MAC, with a v1 MAC also when the key equals the static
// token, in a text that is not canonical, on a request that is not a
// WebSocket upgrade, and on a server without the key file. The proxy
// refuses it before it dials.
func TestCA64V2Refusals(t *testing.T) {
	now := time.Unix(1700000000, 0)
	exp := now.Add(time.Hour)
	good := portproxy.CapabilityV2(v2Key, v2Principal, "", "ate-env", "env1", 8000, exp)
	verify := func(keys []portproxy.CapabilityKey, capability, atespace, id string, port int, at time.Time, binding func(string) (string, error)) error {
		_, err := portproxy.VerifyCapabilityV2(keys, capability, atespace, id, port, at, binding)
		return err
	}
	keys := []portproxy.CapabilityKey{v2Key}
	if got, err := portproxy.VerifyCapabilityV2(keys, good, "ate-env", "env1", 8000, now, noBinding); err != nil || got != v2Principal {
		t.Fatalf("valid capability = %q, %v; want %q", got, err, v2Principal)
	}
	parts := strings.Split(good, ".")
	join := func(i int, v string) string {
		p := append([]string(nil), parts...)
		p[i] = v
		return strings.Join(p, ".")
	}
	// A v1 MAC keyed with a token equal to the key's secret.
	v1 := portproxy.Capability(string(v2Key.Secret), "ate-env", "env1", 8000, exp)
	v1MAC := v1[strings.LastIndex(v1, ".")+1:]
	// A principal whose base64url text has non-zero trailing bits: "x" is
	// "eA", and "eB" decodes to "x" without Strict.
	short := portproxy.CapabilityV2(v2Key, "x", "", "ate-env", "env1", 8000, exp)
	shortParts := strings.Split(short, ".")
	if shortParts[3] != "eA" {
		t.Fatalf("principal text = %q, want eA", shortParts[3])
	}
	other := portproxy.CapabilityKey{ID: "k2", Secret: v2Key.Secret}
	for name, tc := range map[string]struct {
		keys       []portproxy.CapabilityKey
		capability string
		atespace   string
		id         string
		port       int
		at         time.Time
	}{
		"another atespace":        {keys, good, "team", "env1", 8000, now},
		"another env":             {keys, good, "ate-env", "env2", 8000, now},
		"another port":            {keys, good, "ate-env", "env1", 8001, now},
		"expired":                 {keys, good, "ate-env", "env1", 8000, now.Add(2 * time.Hour)},
		"at its expiry":           {keys, good, "ate-env", "env1", 8000, exp},
		"too far ahead":           {keys, portproxy.CapabilityV2(v2Key, v2Principal, "", "ate-env", "env1", 8000, now.Add(portproxy.MaxCapabilityTTL+time.Second)), "ate-env", "env1", 8000, now},
		"unknown key id":          {[]portproxy.CapabilityKey{other}, good, "ate-env", "env1", 8000, now},
		"no key":                  {nil, good, "ate-env", "env1", 8000, now},
		"same secret, other id":   {[]portproxy.CapabilityKey{v2Key, other}, join(2, "k2"), "ate-env", "env1", 8000, now},
		"another principal":       {keys, join(3, base64.RawURLEncoding.EncodeToString([]byte("token:static"))), "ate-env", "env1", 8000, now},
		"changed mac":             {keys, join(4, strings.Repeat("0", 64)), "ate-env", "env1", 8000, now},
		"v1 mac, key = token":     {keys, join(4, v1MAC), "ate-env", "env1", 8000, now},
		"v1 text, key = token":    {keys, v1, "ate-env", "env1", 8000, now},
		"trailing bits":           {keys, strings.Replace(short, ".eA.", ".eB.", 1), "ate-env", "env1", 8000, now},
		"padded principal":        {keys, join(3, parts[3]+"=="), "ate-env", "env1", 8000, now},
		"line break in principal": {keys, join(3, parts[3][:4]+"\n"+parts[3][4:]), "ate-env", "env1", 8000, now},
		"newline in principal":    {keys, portproxy.CapabilityV2(v2Key, "a\nb", "", "ate-env", "env1", 8000, exp), "ate-env", "env1", 8000, now},
		"empty principal":         {keys, join(3, ""), "ate-env", "env1", 8000, now},
		"uppercase mac":           {keys, join(4, strings.ToUpper(parts[4])), "ate-env", "env1", 8000, now},
		"signed expiry":           {keys, join(1, "+"+parts[1]), "ate-env", "env1", 8000, now},
		"leading zero expiry":     {keys, join(1, "0"+parts[1]), "ate-env", "env1", 8000, now},
		"extra part":              {keys, good + ".x", "ate-env", "env1", 8000, now},
		"another version":         {keys, join(0, "v3"), "ate-env", "env1", 8000, now},
		"uppercase key id":        {[]portproxy.CapabilityKey{{ID: "K1", Secret: v2Key.Secret}}, portproxy.CapabilityV2(portproxy.CapabilityKey{ID: "K1", Secret: v2Key.Secret}, v2Principal, "", "ate-env", "env1", 8000, exp), "ate-env", "env1", 8000, now},
	} {
		if err := verify(tc.keys, tc.capability, tc.atespace, tc.id, tc.port, tc.at, noBinding); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	// The token binding is part of the MAC.
	if err := verify(keys, good, "ate-env", "env1", 8000, now, func(string) (string, error) { return "x", nil }); err == nil {
		t.Error("another token binding: accepted")
	}
	// A codes.Internal error from the binding callback propagates unchanged
	// even for a token:static capability signed with a non-empty TokenBinding.
	staticCap := portproxy.CapabilityV2(v2Key, apiservice.PrincipalStaticToken, portproxy.TokenBinding("s3cret"), "ate-env", "env1", 8000, exp)
	errDown := status.Error(codes.Internal, "down")
	if err := verify(keys, staticCap, "ate-env", "env1", 8000, now, func(string) (string, error) { return "", errDown }); err != errDown {
		t.Errorf("internal binding error = %v, want %v", err, errDown)
	}
	// Any non-Internal binding error returns the generic capability error,
	// even when the capability has an empty binding.
	errRefused := errors.New("refused")
	if err := verify(keys, good, "ate-env", "env1", 8000, now, func(string) (string, error) { return "", errRefused }); err == nil || err == errRefused {
		t.Errorf("non-internal binding error = %v, want generic capability error", err)
	}

	// Through the proxy, a refused capability never dials.
	upgrade := []string{"Connection: Upgrade", "Upgrade: websocket"}
	const events = "/v1alpha/envs/env1/ports/8000/ws"
	valid := portproxy.CapabilityV2(v2Key, v2Principal, "", "ate-env", "env1", 8000, time.Now().Add(time.Hour))
	s, addr, seen := capabilitySetupWith(t, v2Authenticator(t), nil)
	noKeys, noKeysAddr, noKeysSeen := capabilitySetup(t)
	for name, tc := range map[string]struct {
		addr    string
		headers []string
	}{
		"plain request":         {addr, []string{"Authorization: " + basic(valid)}},
		"other upgrade":         {addr, []string{"Connection: Upgrade", "Upgrade: echo", "Authorization: " + basic(valid)}},
		"another env":           {addr, append(upgrade, "Authorization: "+basic(portproxy.CapabilityV2(v2Key, v2Principal, "", "ate-env", "env2", 8000, time.Now().Add(time.Hour))))},
		"server without keys":   {noKeysAddr, append(upgrade, "Authorization: "+basic(valid))},
		"principal not in form": {addr, append(upgrade, "Authorization: "+basic(portproxy.CapabilityV2(v2Key, "anonymous", "", "ate-env", "env1", 8000, time.Now().Add(time.Hour))))},
	} {
		if code := rawRequest(t, tc.addr, events, tc.headers...); code != http.StatusUnauthorized {
			t.Errorf("%s: got %d, want 401", name, code)
		}
	}
	if n := s.router.connectCount() + noKeys.router.connectCount(); n != 0 {
		t.Errorf("refused capabilities dialed the router %d times, want 0", n)
	}
	if got := len(seen()) + len(noKeysSeen()); got != 0 {
		t.Errorf("refused capabilities reached the daemon %d times, want 0", got)
	}
}

// TestCA64V2ChangedByteNeverVerifies checks CA-64: a v2 capability with any
// one byte changed, to any other value, never verifies.
func TestCA64V2ChangedByteNeverVerifies(t *testing.T) {
	now := time.Unix(1700000000, 0)
	rapid.Check(t, func(t *rapid.T) {
		key := portproxy.CapabilityKey{
			ID:     rapid.StringMatching(`[a-z0-9-]{1,32}`).Draw(t, "keyID"),
			Secret: rapid.SliceOfN(rapid.Byte(), 32, 64).Draw(t, "secret"),
		}
		principal := string(rapid.SliceOfN(rapid.ByteRange(0x20, 0x7e), 1, 64).Draw(t, "principal"))
		binding := rapid.SampledFrom([]string{"", portproxy.TokenBinding("tok")}).Draw(t, "binding")
		ttl := time.Duration(rapid.Int64Range(1, int64(portproxy.MaxCapabilityTTL/time.Second)).Draw(t, "ttl")) * time.Second
		port := rapid.IntRange(1, 65535).Draw(t, "port")
		good := portproxy.CapabilityV2(key, principal, binding, "ate-env", "env1", port, now.Add(ttl))
		bindingOf := func(string) (string, error) { return binding, nil }
		keys := []portproxy.CapabilityKey{key}
		if got, err := portproxy.VerifyCapabilityV2(keys, good, "ate-env", "env1", port, now, bindingOf); err != nil || got != principal {
			t.Fatalf("valid capability %q = %q, %v; want %q", good, got, err, principal)
		}
		i := rapid.IntRange(0, len(good)-1).Draw(t, "index")
		b := rapid.Byte().Filter(func(b byte) bool { return b != good[i] }).Draw(t, "byte")
		changed := good[:i] + string([]byte{b}) + good[i+1:]
		if got, err := portproxy.VerifyCapabilityV2(keys, changed, "ate-env", "env1", port, now, bindingOf); err == nil {
			t.Fatalf("byte %d of %q changed to %q verified as %q", i, good, b, got)
		}
	})
}

// TestCA64V2NotForwarded checks CA-64: a valid v2 capability opens the
// WebSocket as its principal, and the daemon never sees it.
func TestCA64V2NotForwarded(t *testing.T) {
	var mu sync.Mutex
	var principals []string
	authorize := func(principal, atespace string) error {
		mu.Lock()
		defer mu.Unlock()
		principals = append(principals, principal+"@"+atespace)
		return nil
	}
	_, addr, seen := capabilitySetupWith(t, v2Authenticator(t), authorize)
	valid := portproxy.CapabilityV2(v2Key, v2Principal, "", "ate-env", "env1", 8000, time.Now().Add(time.Hour))
	if code := rawRequest(t, addr, "/v1alpha/envs/env1/ports/8000/ws", "Connection: Upgrade", "Upgrade: websocket", "Authorization: "+basic(valid)); code != http.StatusSwitchingProtocols {
		t.Fatalf("upgrade with a valid v2 capability: got %d, want 101", code)
	}
	got := seen()
	if len(got) != 1 {
		t.Fatalf("daemon got %d requests, want 1", len(got))
	}
	if v := got[0].Header.Get("Authorization"); v != "" {
		t.Errorf("daemon saw Authorization %q; the capability must not reach it", v)
	}
	mu.Lock()
	defer mu.Unlock()
	if want := v2Principal + "@ate-env"; len(principals) != 1 || principals[0] != want {
		t.Errorf("authorized %q, want [%q]", principals, want)
	}
}

// TestCA64EnvAuthorizationWins checks CA-64: next to X-Env-Authorization, the
// header authenticates the request and the v2 capability is dropped, valid
// or not.
func TestCA64EnvAuthorizationWins(t *testing.T) {
	var mu sync.Mutex
	var principals []string
	authorize := func(principal, _ string) error {
		mu.Lock()
		defer mu.Unlock()
		principals = append(principals, principal)
		return nil
	}
	_, addr, seen := capabilitySetupWith(t, v2Authenticator(t), authorize)
	valid := portproxy.CapabilityV2(v2Key, v2Principal, "", "ate-env", "env1", 8000, time.Now().Add(time.Hour))
	expired := portproxy.CapabilityV2(v2Key, v2Principal, "", "ate-env", "env1", 8000, time.Now().Add(-time.Minute))
	for name, capability := range map[string]string{"valid": valid, "expired": expired} {
		for _, extra := range [][]string{nil, {"Connection: Upgrade", "Upgrade: websocket"}} {
			headers := append([]string{portproxy.EnvAuthorizationHeader + ": Bearer s3cret", "Authorization: " + basic(capability)}, extra...)
			if code := rawRequest(t, addr, "/v1alpha/envs/env1/ports/8000/ws", headers...); code >= 400 {
				t.Errorf("%s capability with %s (upgrade %v): got %d", name, portproxy.EnvAuthorizationHeader, extra != nil, code)
			}
		}
	}
	for _, r := range seen() {
		if v := r.Header.Get("Authorization"); v != "" {
			t.Errorf("daemon saw Authorization %q; the capability must be dropped", v)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	for _, p := range principals {
		if p != apiservice.PrincipalStaticToken {
			t.Errorf("authorized %q, want %q: the header wins", p, apiservice.PrincipalStaticToken)
		}
	}
	if len(principals) != 4 {
		t.Errorf("authorized %d requests, want 4", len(principals))
	}
}
