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

package apiservice_test

import (
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/portproxy"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	trainerPrincipal = "mtls:spiffe://cluster.local/ns/rl/sa/trainer"
	oidcTestSubject  = "system:serviceaccount:rl:trainer"
	oidcPrincipal    = "oidc:cluster:" + oidcTestSubject
)

// capKey returns the key with id whose secret is 32 bytes derived from id.
func capKey(id string) portproxy.CapabilityKey {
	return portproxy.CapabilityKey{ID: id, Secret: []byte(strings.Repeat(id+".", 32)[:32])}
}

// keysYAML returns a key file that lists the keys of ids, in order.
func keysYAML(ids ...string) string {
	if len(ids) == 0 {
		return "keys: []\n"
	}
	var b strings.Builder
	b.WriteString("keys:\n")
	for _, id := range ids {
		b.WriteString("  - id: " + id + "\n    secret: " + base64.StdEncoding.EncodeToString(capKey(id).Secret) + "\n")
	}
	return b.String()
}

// newCapKeys writes data to a new key file and loads it.
func newCapKeys(t *testing.T, data string, logf func(string, ...any)) (*apiservice.PortCapabilityKeys, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "keys.yaml")
	writeTokens(t, path, data)
	keys, err := apiservice.NewPortCapabilityKeysFromFile(path, logf)
	if err != nil {
		t.Fatal(err)
	}
	return keys, path
}

// signV2 returns a v2 capability for env1:8000 in ate-env, valid for an hour.
func signV2(key portproxy.CapabilityKey, principal, binding string) string {
	return portproxy.CapabilityV2(key, principal, binding, "ate-env", "env1", 8000, time.Now().Add(time.Hour))
}

// checkV2 checks capability for env1:8000 in ate-env.
func checkV2(auth *apiservice.Authenticator, capability string) (string, error) {
	return auth.CheckCapability(capability, "ate-env", "env1", 8000)
}

// wantPrincipal fails t unless capability authenticates as want.
func wantPrincipal(t *testing.T, auth *apiservice.Authenticator, what, capability, want string) {
	t.Helper()
	if got, err := checkV2(auth, capability); err != nil || got != want {
		t.Errorf("%s = %q, %v; want %q", what, got, err, want)
	}
}

// wantRefused fails t unless capability gets Unauthenticated.
func wantRefused(t *testing.T, auth *apiservice.Authenticator, what, capability string) {
	t.Helper()
	if got, err := checkV2(auth, capability); status.Code(err) != codes.Unauthenticated {
		t.Errorf("%s = %q, %v; want Unauthenticated", what, got, err)
	}
}

// testOIDCAuth returns an OIDC authenticator with the provider "cluster". It
// fetches nothing.
func testOIDCAuth(t *testing.T) *apiservice.OIDCAuth {
	t.Helper()
	path := filepath.Join(t.TempDir(), "oidc.yaml")
	writeTokens(t, path, "jwtProviders:\n- name: cluster\n  issuer: https://issuer.test\n  audiences: [ate-env]\n")
	a, err := apiservice.NewOIDCAuthFromFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// TestCA65KeyFileStartChecks checks CA-65: the loader refuses a missing or
// zero-byte file, a file without keys, unknown fields, a duplicate id, an
// id outside the charset, and a secret that is not standard base64 with
// padding or is shorter than 32 bytes. Errors never name a secret.
func TestCA65KeyFileStartChecks(t *testing.T) {
	dir := t.TempDir()
	good := base64.StdEncoding.EncodeToString(capKey("k1").Secret)
	short := base64.StdEncoding.EncodeToString(make([]byte, 31))
	unpadded := strings.TrimRight(base64.StdEncoding.EncodeToString(make([]byte, 32)), "=")
	urlSafe := base64.URLEncoding.EncodeToString([]byte(strings.Repeat("\xff", 33)))
	for name, tc := range map[string]struct{ data, want string }{
		"zero bytes":             {"", "empty"},
		"only whitespace":        {"\n  \n", "empty"},
		"no keys field":          {"other: 1\n", "unknown field"},
		"null keys":              {"keys:\n", "no keys field"},
		"comment only":           {"# keys: []\n", "no keys field"},
		"unknown top":            {"keys: []\nextra: 1\n", "unknown field"},
		"unknown in key":         {"keys:\n  - id: k1\n    secret: " + good + "\n    note: x\n", "unknown field"},
		"case of keys":           {"Keys: []\n", "unknown field"},
		"case of id":             {"keys:\n  - ID: k1\n    secret: " + good + "\n", "unknown field"},
		"duplicate id":           {"keys:\n  - id: k1\n    secret: " + good + "\n  - id: k1\n    secret: " + good + "\n", "key 2: the id repeats key 1"},
		"empty id":               {"keys:\n  - id: \"\"\n    secret: " + good + "\n", "key 1: the id"},
		"uppercase id":           {"keys:\n  - id: K1\n    secret: " + good + "\n", "key 1: the id"},
		"long id":                {"keys:\n  - id: " + strings.Repeat("a", 33) + "\n    secret: " + good + "\n", "key 1: the id"},
		"dot in id":              {"keys:\n  - id: k.1\n    secret: " + good + "\n", "key 1: the id"},
		"short secret":           {"keys:\n  - id: k1\n    secret: " + short + "\n", "shorter than 32 bytes"},
		"no secret":              {"keys:\n  - id: k1\n", "shorter than 32 bytes"},
		"unpadded secret":        {"keys:\n  - id: k1\n    secret: " + unpadded + "\n", "not standard base64"},
		"base64url secret":       {"keys:\n  - id: k1\n    secret: " + urlSafe + "\n", "not standard base64"},
		"secret as a field name": {"keys:\n  - {id: k1, " + good + "}\n", "key 1: an unknown field"},
		"secret at top level":    {good + ": 1\n", "unknown field"},
		"two documents":          {"keys: []\n---\nkeys: []\n", "more than one YAML document"},
		"line break in secret":   {"keys:\n  - id: k1\n    secret: \"" + good[:20] + "\\n" + good[20:] + "\"\n", "not standard base64"},
	} {
		path := filepath.Join(dir, strings.ReplaceAll(name, " ", "-"))
		writeTokens(t, path, tc.data)
		_, err := apiservice.NewPortCapabilityKeysFromFile(path, t.Logf)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want one with %q", name, err, tc.want)
			continue
		}
		for _, secret := range []string{good, short, unpadded, urlSafe} {
			if strings.Contains(err.Error(), secret) {
				t.Errorf("%s: the error names a secret: %v", name, err)
			}
		}
	}
	if _, err := apiservice.NewPortCapabilityKeysFromFile(filepath.Join(dir, "missing"), t.Logf); err == nil {
		t.Error("a missing file loaded")
	}
	// A directory cannot be read as a file.
	if _, err := apiservice.NewPortCapabilityKeysFromFile(dir, t.Logf); err == nil {
		t.Error("an unreadable path loaded")
	}
	if _, path := newCapKeys(t, keysYAML("k2", "k1"), t.Logf); path == "" {
		t.Error("a valid file did not load")
	}
}

// TestCA66FirstKeySignsAllVerify checks CA-66: Sign uses the first key of
// the file, and a capability of each listed key verifies.
func TestCA66FirstKeySignsAllVerify(t *testing.T) {
	keys, _ := newCapKeys(t, keysYAML("k2", "k1"), t.Logf)
	auth := apiservice.NewAuthenticator(nil, nil, true, nil, keys)
	signed, err := keys.Sign(trainerPrincipal, "", "ate-env", "env1", 8000, time.Now().Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if want := signV2(capKey("k2"), trainerPrincipal, ""); strings.Split(signed, ".")[2] != "k2" || len(signed) != len(want) {
		t.Errorf("Sign = %q, want a capability of key k2", signed)
	}
	wantPrincipal(t, auth, "Sign's capability", signed, trainerPrincipal)
	for _, id := range []string{"k1", "k2"} {
		wantPrincipal(t, auth, "a capability of "+id, signV2(capKey(id), trainerPrincipal, ""), trainerPrincipal)
	}
	wantRefused(t, auth, "a capability of an unlisted key", signV2(capKey("k3"), trainerPrincipal, ""))
	wantRefused(t, auth, "a listed id with another secret", signV2(portproxy.CapabilityKey{ID: "k1", Secret: capKey("k3").Secret}, trainerPrincipal, ""))
}

// TestCA66RemovedKeyRevokes checks CA-66: after a key is removed from the
// file, also the only key, its capabilities get 401 on the next check.
func TestCA66RemovedKeyRevokes(t *testing.T) {
	keys, path := newCapKeys(t, keysYAML("k2", "k1"), t.Logf)
	auth := apiservice.NewAuthenticator(nil, nil, true, nil, keys)
	c1, c2 := signV2(capKey("k1"), trainerPrincipal, ""), signV2(capKey("k2"), trainerPrincipal, "")
	wantPrincipal(t, auth, "k1 before", c1, trainerPrincipal)
	writeTokens(t, path, keysYAML("k2"))
	wantRefused(t, auth, "k1 after its removal", c1)
	wantPrincipal(t, auth, "k2 after k1's removal", c2, trainerPrincipal)
	writeTokens(t, path, keysYAML())
	wantRefused(t, auth, "k2 after the only key's removal", c2)
}

// TestCA67KeyFileReload checks CA-67: a changed file replaces the keys for
// the next sign and check.
func TestCA67KeyFileReload(t *testing.T) {
	logs := &logRecorder{}
	keys, path := newCapKeys(t, keysYAML("k1"), logs.logf)
	auth := apiservice.NewAuthenticator(nil, nil, true, nil, keys)
	c2 := signV2(capKey("k2"), trainerPrincipal, "")
	wantRefused(t, auth, "k2 before it is added", c2)
	writeTokens(t, path, keysYAML("k2", "k1"))
	wantPrincipal(t, auth, "k2 after it is added", c2, trainerPrincipal)
	signed, err := keys.Sign(trainerPrincipal, "", "ate-env", "env1", 8000, time.Now().Add(time.Hour))
	if err != nil || strings.Split(signed, ".")[2] != "k2" {
		t.Errorf("Sign after reload = %q, %v; want a capability of k2", signed, err)
	}
	if !strings.Contains(logs.all(), "loaded 2 keys") {
		t.Errorf("the log lacks the reload:\n%s", logs.all())
	}
}

// TestCA67InvalidKeyFileKeepsLast checks CA-67: a change that fails to read
// or to validate, including a zero-byte file and one without keys, keeps the
// last valid keys and is logged once per change, without a secret.
func TestCA67InvalidKeyFileKeepsLast(t *testing.T) {
	logs := &logRecorder{}
	keys, path := newCapKeys(t, keysYAML("k1"), logs.logf)
	auth := apiservice.NewAuthenticator(nil, nil, true, nil, keys)
	c1 := signV2(capKey("k1"), trainerPrincipal, "")
	for name, data := range map[string]string{
		"zero bytes":   "",
		"no keys":      "other: []\n",
		"bad secret":   "keys:\n  - id: k2\n    secret: c2hvcnQ=\n",
		"duplicate id": keysYAML("k1", "k1"),
	} {
		writeTokens(t, path, data)
		before := strings.Count(logs.all(), "keeping the last 1 keys")
		for range 3 {
			wantPrincipal(t, auth, name+": k1", c1, trainerPrincipal)
		}
		if got := strings.Count(logs.all(), "keeping the last 1 keys") - before; got != 1 {
			t.Errorf("%s: logged %d times, want once:\n%s", name, got, logs.all())
		}
	}
	// Two changes with the same error are two changes, each logged once.
	writeTokens(t, path, keysYAML("k2", "k2"))
	checkV2(auth, c1)
	writeTokens(t, path, keysYAML("k3", "k3"))
	checkV2(auth, c1)
	if got := strings.Count(logs.all(), "key 2: the id repeats key 1"); got != 3 {
		t.Errorf("three changes with a repeated id logged %d times, want 3:\n%s", got, logs.all())
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	wantPrincipal(t, auth, "missing file: k1", c1, trainerPrincipal)
	wantPrincipal(t, auth, "missing file again: k1", c1, trainerPrincipal)
	if got := strings.Count(logs.all(), "no such file"); got != 1 {
		t.Errorf("a missing file logged %d times, want once:\n%s", got, logs.all())
	}
	if out := logs.all(); strings.Contains(out, base64.StdEncoding.EncodeToString(capKey("k1").Secret)) || strings.Contains(out, "c2hvcnQ=") {
		t.Errorf("the log names a secret:\n%s", out)
	}
}

// TestCA67EmptyKeyListRevokesAll checks CA-65 and CA-67: an explicit empty
// list, at start or in a changed file, refuses every v2 capability and
// makes Sign fail with an error that names the file, and MintPortCapability
// answer FailedPrecondition that names it, until a key is added.
func TestCA67EmptyKeyListRevokesAll(t *testing.T) {
	logs := &logRecorder{}
	keys, path := newCapKeys(t, keysYAML(), logs.logf)
	if !strings.Contains(logs.all(), path) || !strings.Contains(logs.all(), "holds no key") {
		t.Errorf("an empty list at start logged no warning that names the file:\n%s", logs.all())
	}
	auth := apiservice.NewAuthenticator(nil, nil, true, nil, keys)
	c1 := signV2(capKey("k1"), trainerPrincipal, "")
	wantRefused(t, auth, "k1 with an empty list at start", c1)
	if _, err := keys.Sign(trainerPrincipal, "", "ate-env", "env1", 8000, time.Now().Add(time.Hour)); err == nil || !strings.Contains(err.Error(), path) {
		t.Errorf("Sign with an empty list = %v, want an error that names %s", err, path)
	}
	writeTokens(t, path, keysYAML("k1"))
	wantPrincipal(t, auth, "k1 after it is added", c1, trainerPrincipal)
	writeTokens(t, path, keysYAML())
	wantRefused(t, auth, "k1 after a change to an empty list", c1)
	if _, err := keys.Sign(trainerPrincipal, "", "ate-env", "env1", 8000, time.Now().Add(time.Hour)); err == nil || !strings.Contains(err.Error(), path) {
		t.Errorf("Sign after a change to an empty list = %v, want an error that names %s", err, path)
	}
	// A nil logf defaults to log.Printf and never panics on keys: [] or reload.
	nilKeys, nilPath := newCapKeys(t, keysYAML(), nil)
	nilAuth := apiservice.NewAuthenticator(nil, nil, true, nil, nilKeys)
	wantRefused(t, nilAuth, "nil logf empty list", c1)
	writeTokens(t, nilPath, keysYAML("k1"))
	wantPrincipal(t, nilAuth, "nil logf after reload", c1, trainerPrincipal)

	// MintPortCapability answers FailedPrecondition that names the file.
	e := newMintEnv(t, mintOptions{keys: keysYAML()})
	wantMintCode(t, e, "mint with an empty list at start", mintStaticToken, env1Port8000(), codes.FailedPrecondition, e.keysPath)
	writeTokens(t, e.keysPath, keysYAML("k2"))
	resp, err := e.mint(mintStaticToken, env1Port8000())
	if err != nil || strings.Split(resp.GetCapability(), ".")[2] != "k2" {
		t.Errorf("mint after a key is added = %v, %v; want a capability of k2", resp, err)
	}
	writeTokens(t, e.keysPath, keysYAML())
	wantMintCode(t, e, "mint after a change to an empty list", mintStaticToken, env1Port8000(), codes.FailedPrecondition, e.keysPath)
}

// TestCA69V1StillStaticToken checks CA-69: with -auth-token-file, a v1
// capability authenticates as token:static with or without the key file.
func TestCA69V1StillStaticToken(t *testing.T) {
	static, err := apiservice.NewBearerAuth("static-token-value")
	if err != nil {
		t.Fatal(err)
	}
	keys, _ := newCapKeys(t, keysYAML("k1"), t.Logf)
	v1 := portproxy.Capability("static-token-value", "ate-env", "env1", 8000, time.Now().Add(time.Hour))
	for name, auth := range map[string]*apiservice.Authenticator{
		"without the key file": apiservice.NewAuthenticator(static, nil, false, nil, nil),
		"with the key file":    apiservice.NewAuthenticator(static, nil, true, nil, keys),
	} {
		wantPrincipal(t, auth, name, v1, apiservice.PrincipalStaticToken)
		wantRefused(t, auth, name+", keyed with another token", portproxy.Capability("other", "ate-env", "env1", 8000, time.Now().Add(time.Hour)))
	}
}

// TestCA69V1WithoutStaticToken checks CA-69: without -auth-token-file, a v1
// capability gets 401, also next to the key file and the other
// authenticators.
func TestCA69V1WithoutStaticToken(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tokens")
	writeTokens(t, path, "alice: "+aliceToken+"\n")
	named, err := apiservice.NewNamedTokensFromFile(path, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	keys, _ := newCapKeys(t, keysYAML("k1"), t.Logf)
	auth := apiservice.NewAuthenticator(nil, named, true, testOIDCAuth(t), keys)
	for _, token := range []string{aliceToken, string(capKey("k1").Secret), ""} {
		wantRefused(t, auth, "a v1 capability keyed with "+token, portproxy.Capability(token, "ate-env", "env1", 8000, time.Now().Add(time.Hour)))
	}
}

// TestCA70PrincipalNoLongerAuthenticates checks CA-70: a v2 capability gets
// 401 when the server could not authenticate its principal's prefix.
func TestCA70PrincipalNoLongerAuthenticates(t *testing.T) {
	static, err := apiservice.NewBearerAuth("static-token-value")
	if err != nil {
		t.Fatal(err)
	}
	tokensPath := filepath.Join(t.TempDir(), "tokens")
	writeTokens(t, tokensPath, "alice: "+aliceToken+"\n")
	named, err := apiservice.NewNamedTokensFromFile(tokensPath, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	oidc := testOIDCAuth(t)
	keys, _ := newCapKeys(t, keysYAML("k1"), t.Logf)
	k := capKey("k1")
	staticCap := signV2(k, apiservice.PrincipalStaticToken, portproxy.TokenBinding("static-token-value"))
	aliceCap := signV2(k, "token:alice", portproxy.TokenBinding(aliceToken))
	mtlsCap := signV2(k, trainerPrincipal, "")
	oidcCap := signV2(k, oidcPrincipal, "")

	all := apiservice.NewAuthenticator(static, named, true, oidc, keys)
	for capability, want := range map[string]string{staticCap: apiservice.PrincipalStaticToken, aliceCap: "token:alice", mtlsCap: trainerPrincipal, oidcCap: oidcPrincipal} {
		wantPrincipal(t, all, "with every authenticator, "+want, capability, want)
	}
	none := apiservice.NewAuthenticator(nil, nil, false, nil, keys)
	for name, tc := range map[string]struct {
		auth       *apiservice.Authenticator
		capability string
	}{
		"token:static without -auth-token-file":         {none, staticCap},
		"token:<name> without -auth-tokens-file":        {none, aliceCap},
		"token:<name> not in the file":                  {all, signV2(k, "token:bob", portproxy.TokenBinding(bobToken))},
		"mtls: without -tls-client-ca-file":             {apiservice.NewAuthenticator(static, named, false, oidc, keys), mtlsCap},
		"mtls: with an invalid SPIFFE ID":               {all, signV2(k, "mtls:spiffe://cluster.local/../x", "")},
		"oidc: without -oidc-config-file":               {none, oidcCap},
		"oidc: of another provider":                     {all, signV2(k, "oidc:other:"+oidcTestSubject, "")},
		"oidc: with an empty sub":                       {all, signV2(k, "oidc:cluster:", "")},
		"oidc: without a sub":                           {all, signV2(k, "oidc:cluster", "")},
		"anonymous":                                     {all, signV2(k, apiservice.PrincipalAnonymous, "")},
		"an unknown prefix":                             {all, signV2(k, "spiffe://cluster.local/ns/rl/sa/trainer", "")},
		"token:static with another token's binding":     {all, signV2(k, apiservice.PrincipalStaticToken, portproxy.TokenBinding(aliceToken))},
		"mtls: with a token binding":                    {all, signV2(k, trainerPrincipal, portproxy.TokenBinding("static-token-value"))},
		"a v2 capability on a server without key files": {apiservice.NewAuthenticator(static, named, true, oidc, nil), mtlsCap},
	} {
		wantRefused(t, tc.auth, name, tc.capability)
	}
}

// TestCA71NamedTokenCapability checks CA-71: with -auth-tokens-file and the
// key file, a token:<name> capability bound to that name's token
// authenticates as token:<name>, and as no other principal.
func TestCA71NamedTokenCapability(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tokens")
	writeTokens(t, path, "alice: "+aliceToken+"\nbob: "+bobToken+"\n")
	named, err := apiservice.NewNamedTokensFromFile(path, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	keys, _ := newCapKeys(t, keysYAML("k1"), t.Logf)
	auth := apiservice.NewAuthenticator(nil, named, false, nil, keys)
	signed, err := keys.Sign("token:alice", portproxy.TokenBinding(aliceToken), "ate-env", "env1", 8000, time.Now().Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	wantPrincipal(t, auth, "alice's capability", signed, "token:alice")
	wantRefused(t, auth, "alice's principal bound to bob's token", signV2(capKey("k1"), "token:alice", portproxy.TokenBinding(bobToken)))
	wantRefused(t, auth, "alice's principal without a binding", signV2(capKey("k1"), "token:alice", ""))
}

// TestCA71NamedTokenRemovalRevokes checks CA-71: after a reload removes the
// name from the named tokens file, its capability gets 401.
func TestCA71NamedTokenRemovalRevokes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tokens")
	writeTokens(t, path, "alice: "+aliceToken+"\nbob: "+bobToken+"\n")
	named, err := apiservice.NewNamedTokensFromFile(path, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	keys, _ := newCapKeys(t, keysYAML("k1"), t.Logf)
	auth := apiservice.NewAuthenticator(nil, named, false, nil, keys)
	alice := signV2(capKey("k1"), "token:alice", portproxy.TokenBinding(aliceToken))
	bob := signV2(capKey("k1"), "token:bob", portproxy.TokenBinding(bobToken))
	wantPrincipal(t, auth, "alice before", alice, "token:alice")
	writeTokens(t, path, "bob: "+bobToken+"\n")
	wantRefused(t, auth, "alice after her removal", alice)
	wantPrincipal(t, auth, "bob after alice's removal", bob, "token:bob")
}

// TestCA78StaticTokenRotationRevokes checks CA-78: after -auth-token-file
// changes to another token, each v2 capability of token:static signed or
// minted before gets 401, one signed or minted after passes, and mtls: and
// oidc: capabilities are unaffected.
func TestCA78StaticTokenRotationRevokes(t *testing.T) {
	tokenPath := filepath.Join(t.TempDir(), "token")
	writeTokens(t, tokenPath, "old-static-token\n")
	static, err := apiservice.NewBearerAuthFromFile(tokenPath)
	if err != nil {
		t.Fatal(err)
	}
	keys, _ := newCapKeys(t, keysYAML("k1"), t.Logf)
	auth := apiservice.NewAuthenticator(static, nil, true, testOIDCAuth(t), keys)
	k := capKey("k1")
	before := signV2(k, apiservice.PrincipalStaticToken, portproxy.TokenBinding("old-static-token"))
	mtlsCap, oidcCap := signV2(k, trainerPrincipal, ""), signV2(k, oidcPrincipal, "")
	wantPrincipal(t, auth, "token:static before the rotation", before, apiservice.PrincipalStaticToken)
	writeTokens(t, tokenPath, "new-static-token\n")
	wantRefused(t, auth, "token:static of the old token after the rotation", before)
	newStatic := signV2(k, apiservice.PrincipalStaticToken, portproxy.TokenBinding("new-static-token"))
	wantPrincipal(t, auth, "token:static of the new token", newStatic, apiservice.PrincipalStaticToken)
	wantPrincipal(t, auth, "mtls: after the rotation", mtlsCap, trainerPrincipal)
	wantPrincipal(t, auth, "oidc: after the rotation", oidcCap, oidcPrincipal)
	// When -auth-token-file becomes unreadable, verifying a token:static v2
	// capability returns codes.Internal (matching v1), while mtls: and oidc:
	// capabilities stay unaffected.
	if err := os.Remove(tokenPath); err != nil {
		t.Fatal(err)
	}
	if got, err := checkV2(auth, newStatic); status.Code(err) != codes.Internal {
		t.Errorf("token:static with unreadable token file = %q, %v; want Internal", got, err)
	}
	wantPrincipal(t, auth, "mtls: with unreadable token file", mtlsCap, trainerPrincipal)

	// MintPortCapability binds the bearer token of the call.
	e := newMintEnv(t, mintOptions{keys: keysYAML("k1")})
	minted, err := e.mint(mintStaticToken, env1Port8000())
	if err != nil {
		t.Fatal(err)
	}
	wantPrincipal(t, e.auth, "minted token:static before the rotation", minted.GetCapability(), apiservice.PrincipalStaticToken)
	writeTokens(t, e.staticPath, "new-static-token\n")
	wantRefused(t, e.auth, "minted token:static after the rotation", minted.GetCapability())
	after, err := e.mint("new-static-token", env1Port8000())
	if err != nil {
		t.Fatal(err)
	}
	wantPrincipal(t, e.auth, "token:static minted after the rotation", after.GetCapability(), apiservice.PrincipalStaticToken)
}

// TestCA78NamedTokenRotationRevokes checks CA-78: after a reload gives a
// name another token, each v2 capability of that token:<name> signed or
// minted before gets 401, and one signed or minted after passes.
func TestCA78NamedTokenRotationRevokes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tokens")
	writeTokens(t, path, "alice: "+aliceToken+"\nbob: "+bobToken+"\n")
	named, err := apiservice.NewNamedTokensFromFile(path, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	keys, _ := newCapKeys(t, keysYAML("k1"), t.Logf)
	auth := apiservice.NewAuthenticator(nil, named, true, nil, keys)
	k := capKey("k1")
	before := signV2(k, "token:alice", portproxy.TokenBinding(aliceToken))
	bob := signV2(k, "token:bob", portproxy.TokenBinding(bobToken))
	const newAlice = "alice-new-token-0123456789"
	writeTokens(t, path, "alice: "+newAlice+"\nbob: "+bobToken+"\n")
	wantRefused(t, auth, "alice's capability of her old token", before)
	wantPrincipal(t, auth, "alice's capability of her new token", signV2(k, "token:alice", portproxy.TokenBinding(newAlice)), "token:alice")
	wantPrincipal(t, auth, "bob's capability", bob, "token:bob")
	wantPrincipal(t, auth, "an mtls: capability", signV2(k, trainerPrincipal, ""), trainerPrincipal)

	// MintPortCapability binds the named token of the call.
	e := newMintEnv(t, mintOptions{keys: keysYAML("k1")})
	minted, err := e.mint(aliceToken, env1Port8000())
	if err != nil {
		t.Fatal(err)
	}
	mintedBob, err := e.mint(bobToken, env1Port8000())
	if err != nil {
		t.Fatal(err)
	}
	wantPrincipal(t, e.auth, "alice's minted capability before the rotation", minted.GetCapability(), "token:alice")
	writeTokens(t, e.tokensPath, "alice: "+newAlice+"\nbob: "+bobToken+"\n")
	wantRefused(t, e.auth, "alice's minted capability after the rotation", minted.GetCapability())
	wantPrincipal(t, e.auth, "bob's minted capability after alice's rotation", mintedBob.GetCapability(), "token:bob")
	after, err := e.mint(newAlice, env1Port8000())
	if err != nil {
		t.Fatal(err)
	}
	wantPrincipal(t, e.auth, "alice's capability minted after the rotation", after.GetCapability(), "token:alice")
}

// TestCA78CapabilityCarriesNoToken checks CA-78: the text of a token:
// capability carries neither the token nor its binding.
func TestCA78CapabilityCarriesNoToken(t *testing.T) {
	keys, _ := newCapKeys(t, keysYAML("k1"), t.Logf)
	for principal, token := range map[string]string{apiservice.PrincipalStaticToken: "static-token-value", "token:alice": aliceToken} {
		binding := portproxy.TokenBinding(token)
		capability, err := keys.Sign(principal, binding, "ate-env", "env1", 8000, time.Now().Add(time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		for _, part := range []string{token, binding, base64.RawURLEncoding.EncodeToString([]byte(token)), base64.StdEncoding.EncodeToString([]byte(token))} {
			if strings.Contains(capability, part) {
				t.Errorf("%s: capability %q carries %q", principal, capability, part)
			}
		}
	}
}
