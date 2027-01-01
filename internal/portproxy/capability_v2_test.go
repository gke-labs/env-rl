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
	"bytes"
	"encoding/base64"
	"errors"
	"math"
	"math/big"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/gke-labs/env-rl/internal/apiservice"
	"github.com/gke-labs/env-rl/internal/portproxy"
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

// ca82Tuple is the input of one v2 capability mint (CA-82).
type ca82Tuple struct {
	key                          portproxy.CapabilityKey
	principal, binding, atespace string
	id                           string
	port                         int
	expiry                       int64
}

// ca82MaxUnix is the last Unix second that time.Time holds: time.Unix wraps
// after it.
const ca82MaxUnix = math.MaxInt64 - 62135596800

const ca82TTL = int64(portproxy.MaxCapabilityTTL / time.Second)

// ca82Principal draws a principal without a control byte, with UTF-8, '.'
// and ':', after one of the prefixes the authenticators give.
func ca82Principal(t *rapid.T, label string) string {
	prefix := rapid.SampledFrom([]string{"", "token:static", "token:", "mtls:spiffe://", "oidc:https://issuer.example|"}).Draw(t, label+"Prefix")
	body := rapid.StringOfN(rapid.RuneFrom([]rune{'.', ':', '/', '|', 'a', '-', 'é', '世', '\u00a0', '🙂'}, unicode.L, unicode.N, unicode.P, unicode.S), 0, 24, -1).Draw(t, label+"Body")
	if prefix+body == "" {
		return "."
	}
	return prefix + body
}

var ca82Bindings = []string{"", portproxy.TokenBinding("tok"), portproxy.TokenBinding("tok2")}

func ca82Secret(t *rapid.T, label string) []byte {
	return rapid.SliceOfN(rapid.Byte(), 32, 64).Draw(t, label)
}

// ca82Differ draws a value of gen that differs from old.
func ca82Differ[V comparable](t *rapid.T, gen *rapid.Generator[V], old V, label string) V {
	return gen.Filter(func(v V) bool { return v != old }).Draw(t, label)
}

// ca82SatAdd returns a+b, saturated to the int64 range.
func ca82SatAdd(a, b int64) int64 {
	switch {
	case b > 0 && a > math.MaxInt64-b:
		return math.MaxInt64
	case b < 0 && a < math.MinInt64-b:
		return math.MinInt64
	}
	return a + b
}

// ca82InWindow is the CA-82 expiry oracle in exact arithmetic:
// 0 < expiry - now <= MaxCapabilityTTL, and the expiry is a second that
// time.Time holds.
func ca82InWindow(expiry, nowSec, nowNsec int64) bool {
	if expiry > ca82MaxUnix {
		return false
	}
	left := new(big.Int).Mul(big.NewInt(expiry), big.NewInt(1e9))
	left.Sub(left, new(big.Int).Add(new(big.Int).Mul(big.NewInt(nowSec), big.NewInt(1e9)), big.NewInt(nowNsec)))
	return left.Sign() > 0 && left.Cmp(new(big.Int).Mul(big.NewInt(ca82TTL), big.NewInt(1e9))) <= 0
}

// ca82Shift returns T1 with bytes moved across one boundary of the v2 MAC
// input (key id|principal, principal|atespace, atespace|id, id|port,
// port|expiry or expiry|binding), with T1's secret under the new key id.
// It returns false when no boundary of T1 can move. The new expiry is a
// second in which now = expiry - 1 s lies in the window.
func ca82Shift(t *rapid.T, t1 ca82Tuple) (ca82Tuple, bool) {
	type cand struct {
		kind string
		cut  int
	}
	var cands []cand
	keyPrincipal := t1.key.ID + t1.principal
	for c := 1; c < len(keyPrincipal); c++ {
		if c != len(t1.key.ID) && portproxy.ValidCapabilityKeyID(keyPrincipal[:c]) {
			cands = append(cands, cand{"keyID|principal", c})
		}
	}
	principalAtespace := t1.principal + t1.atespace
	for c := 1; c < len(principalAtespace); c++ {
		if c != len(t1.principal) && utf8.ValidString(principalAtespace[:c]) {
			cands = append(cands, cand{"principal|atespace", c})
		}
	}
	atespaceID := t1.atespace + t1.id
	for c := 1; c < len(atespaceID); c++ {
		if c != len(t1.atespace) {
			cands = append(cands, cand{"atespace|id", c})
		}
	}
	idPort := t1.id + strconv.Itoa(t1.port)
	for c := 1; c < len(idPort); c++ {
		if _, ok := ca82Canonical(idPort[c:]); ok && c != len(t1.id) {
			cands = append(cands, cand{"id|port", c})
		}
	}
	portExpiry := strconv.Itoa(t1.port) + strconv.FormatInt(t1.expiry, 10)
	for c := 1; c < len(portExpiry); c++ {
		_, okPort := ca82Canonical(portExpiry[:c])
		if c != len(strconv.Itoa(t1.port)) && okPort && ca82ShiftExpiry(portExpiry[c:]) {
			cands = append(cands, cand{"port|expiry", c})
		}
	}
	expiryBinding := strconv.FormatInt(t1.expiry, 10) + t1.binding
	for c := 1; c <= len(expiryBinding); c++ {
		if c != len(strconv.FormatInt(t1.expiry, 10)) && ca82ShiftExpiry(expiryBinding[:c]) {
			cands = append(cands, cand{"expiry|binding", c})
		}
	}
	if len(cands) == 0 {
		return t1, false
	}
	// Draw the boundary first, so a boundary with few cuts is not rare.
	var kinds []string
	for _, c := range cands {
		if !slices.Contains(kinds, c.kind) {
			kinds = append(kinds, c.kind)
		}
	}
	kind := rapid.SampledFrom(kinds).Draw(t, "shift")
	k := rapid.SampledFrom(slices.DeleteFunc(cands, func(c cand) bool { return c.kind != kind })).Draw(t, "cut")
	f := t1
	switch k.kind {
	case "keyID|principal":
		f.key.ID, f.principal = keyPrincipal[:k.cut], keyPrincipal[k.cut:]
	case "principal|atespace":
		f.principal, f.atespace = principalAtespace[:k.cut], principalAtespace[k.cut:]
	case "atespace|id":
		f.atespace, f.id = atespaceID[:k.cut], atespaceID[k.cut:]
	case "id|port":
		port, _ := ca82Canonical(idPort[k.cut:])
		f.id, f.port = idPort[:k.cut], int(port)
	case "port|expiry":
		port, _ := ca82Canonical(portExpiry[:k.cut])
		f.port = int(port)
		f.expiry, _ = ca82Canonical(portExpiry[k.cut:])
	case "expiry|binding":
		f.expiry, _ = ca82Canonical(expiryBinding[:k.cut])
		f.binding = expiryBinding[k.cut:]
	}
	return f, true
}

// ca82Canonical parses text as an int64 that has no other text form.
func ca82Canonical(text string) (int64, bool) {
	v, err := strconv.ParseInt(text, 10, 64)
	return v, err == nil && strconv.FormatInt(v, 10) == text
}

// ca82ShiftExpiry reports whether text is a canonical expiry e for which
// now = e - 1 s is in the window.
func ca82ShiftExpiry(text string) bool {
	e, ok := ca82Canonical(text)
	return ok && e > math.MinInt64 && e <= ca82MaxUnix
}

// TestCA82CapabilityNotTransferable checks CA-82: a v2 capability minted for
// T1 verifies at T2's target, with T2's binding and T2's key list, exactly
// when the atespaces, ids, ports and bindings are equal, T2's list holds a key
// with T1's key id and T1's secret, and 0 < expiry - now <= 7d. T2 differs
// from T1 in one field, drawn to force near collisions of the MAC input. A
// capability text with a field moved to T2's value never verifies, and a v1
// capability never verifies as v2 (or the reverse), even when the static
// token's bytes equal the key secret.
func TestCA82CapabilityNotTransferable(t *testing.T) {
	keyID := rapid.StringMatching(`[a-z0-9-]{1,32}`)
	name := rapid.StringMatching(`[a-z0-9-]{1,16}`)
	rapid.Check(t, func(t *rapid.T) {
		t1 := ca82Tuple{
			key:       portproxy.CapabilityKey{ID: keyID.Draw(t, "keyID"), Secret: ca82Secret(t, "secret")},
			principal: ca82Principal(t, "principal"),
			binding:   rapid.SampledFrom(ca82Bindings).Draw(t, "binding"),
			atespace:  name.Draw(t, "atespace"),
			id:        name.Draw(t, "id"),
			port:      rapid.IntRange(1, 65535).Draw(t, "port"),
			expiry: rapid.OneOf(
				rapid.Int64Range(1_600_000_000, 2_200_000_000),
				rapid.Int64(),
				rapid.SampledFrom([]int64{math.MaxInt64, math.MaxInt64 - 1, ca82MaxUnix, ca82MaxUnix + 1, math.MinInt64, math.MinInt64 + 1, 0}),
			).Draw(t, "expiry"),
		}
		t2 := t1
		// bindingErr, when set, is what T2's binding function returns.
		var bindingErr error
		field := rapid.SampledFrom([]string{"none", "keyID", "secret", "principal", "binding", "bindingErr",
			"atespace", "id", "atespace/id", "id/port", "port", "expiry"}).Draw(t, "field")
		switch field {
		case "keyID":
			t2.key.ID = ca82Differ(t, rapid.OneOf(keyID, rapid.Just(t1.key.ID+"-"), rapid.Just(t1.key.ID[:len(t1.key.ID)-1])).
				Filter(portproxy.ValidCapabilityKeyID), t1.key.ID, "keyID2")
		case "secret":
			t2.key.Secret = rapid.SliceOfN(rapid.Byte(), 32, 64).
				Filter(func(s []byte) bool { return !bytes.Equal(s, t1.key.Secret) }).Draw(t, "secret2")
		case "principal":
			t2.principal = ca82Differ(t, rapid.Custom(func(t *rapid.T) string { return ca82Principal(t, "principal2") }), t1.principal, "principal2")
		case "binding":
			t2.binding = ca82Differ(t, rapid.SampledFrom(append(ca82Bindings, "x", t1.binding+"0")), t1.binding, "binding2")
		case "bindingErr":
			bindingErr = status.Error(rapid.SampledFrom([]codes.Code{codes.Unauthenticated, codes.Internal}).Draw(t, "code"), "no binding")
		case "atespace":
			t2.atespace = ca82Differ(t, rapid.OneOf(name, rapid.Just(t1.atespace+"-"), rapid.Just(t1.atespace+t1.id)), t1.atespace, "atespace2")
		case "id":
			t2.id = ca82Differ(t, rapid.OneOf(name, rapid.Just(t1.id+"-"), rapid.Just(t1.id+strconv.Itoa(t1.port%10))), t1.id, "id2")
		case "atespace/id":
			// Moves bytes across the boundary: "a" + "-b" against "a-" + "b".
			// With one byte each, the whole id moves.
			joined := t1.atespace + t1.id
			cut := len(joined)
			if len(joined) > 2 {
				cut = ca82Differ(t, rapid.IntRange(1, len(joined)-1), len(t1.atespace), "cut")
			}
			t2.atespace, t2.id = joined[:cut], joined[cut:]
		case "id/port":
			// Moves digits across the boundary: "e" + "10" against "e1" + "0".
			joined := t1.id + strconv.Itoa(t1.port)
			cut := ca82Differ(t, rapid.IntRange(len(t1.id)-1, len(joined)-1), len(t1.id), "cut")
			if p, err := strconv.Atoi(joined[cut:]); err == nil && strconv.Itoa(p) == joined[cut:] && cut > 0 {
				t2.id, t2.port = joined[:cut], p
			} else {
				t2.port = t1.port * 10
			}
		case "port":
			t2.port = ca82Differ(t, rapid.OneOf(rapid.IntRange(1, 65535), rapid.Just(t1.port*10), rapid.Just(t1.port/10), rapid.Just(t1.port+1), rapid.Just(t1.port-1)), t1.port, "port2")
		case "expiry":
			t2.expiry = ca82Differ(t, rapid.OneOf(rapid.Int64(), rapid.Just(ca82SatAdd(t1.expiry, 1)), rapid.Just(ca82SatAdd(t1.expiry, -1)), rapid.Just(ca82SatAdd(t1.expiry, ca82TTL))), t1.expiry, "expiry2")
		}

		// T2's key list holds T2's key and decoys with other ids, some
		// with T1's secret.
		keys := []portproxy.CapabilityKey{t2.key}
		for i, n := 0, rapid.IntRange(0, 3).Draw(t, "decoys"); i < n; i++ {
			id := keyID.Filter(func(id string) bool {
				for _, k := range keys {
					if k.ID == id {
						return false
					}
				}
				return id != t1.key.ID
			}).Draw(t, "decoyID")
			secret := rapid.OneOf(rapid.Just(t1.key.Secret), rapid.SliceOfN(rapid.Byte(), 32, 64)).Draw(t, "decoySecret")
			keys = append(keys, portproxy.CapabilityKey{ID: id, Secret: secret})
		}
		at := rapid.IntRange(0, len(keys)-1).Draw(t, "keyAt")
		keys[0], keys[at] = keys[at], keys[0]

		// now - expiry is one of the window's edges, or 1 s off it, in half
		// of the examples, and a whole second in half of them.
		edges := rapid.SampledFrom([]int64{0, -1, 1, -ca82TTL, -ca82TTL - 1, -ca82TTL + 1})
		offset := rapid.OneOf(edges, edges, rapid.Int64Range(-ca82TTL-86400, 86400), rapid.Int64()).Draw(t, "offset")
		nowSec := min(ca82SatAdd(t1.expiry, offset), ca82MaxUnix)
		nowNsec := rapid.OneOf(rapid.Just(int64(0)), rapid.Just(int64(0)), rapid.SampledFrom([]int64{1, 999_999_999}),
			rapid.Int64Range(0, 999_999_999)).Draw(t, "nsec")
		now := time.Unix(nowSec, nowNsec)

		bindingOf := func(principal string) (string, error) {
			if bindingErr != nil {
				return "", bindingErr
			}
			if principal != t2.principal {
				return "", status.Error(codes.Unauthenticated, "unknown principal")
			}
			return t2.binding, nil
		}
		hasKey := false
		for _, k := range keys {
			hasKey = hasKey || k.ID == t1.key.ID && bytes.Equal(k.Secret, t1.key.Secret)
		}
		want := t1.atespace == t2.atespace && t1.id == t2.id && t1.port == t2.port &&
			t1.principal == t2.principal && t1.binding == t2.binding && bindingErr == nil &&
			hasKey && ca82InWindow(t1.expiry, nowSec, nowNsec)

		capability := portproxy.CapabilityV2(t1.key, t1.principal, t1.binding, t1.atespace, t1.id, t1.port, time.Unix(t1.expiry, 0))
		got, err := portproxy.VerifyCapabilityV2(keys, capability, t2.atespace, t2.id, t2.port, now, bindingOf)
		if want && (err != nil || got != t1.principal) {
			t.Fatalf("field %s: %q at T2 %+v, now %v = %q, %v; want %q", field, capability, t2, now.Unix(), got, err, t1.principal)
		}
		if !want && (err == nil || got != "") {
			t.Fatalf("field %s: %q at T2 %+v, now %v verified as %q", field, capability, t2, now.Unix(), got)
		}

		// A text with its expiry, key id or principal moved to T2's
		// value never verifies, at T2's target or at T1's.
		parts := strings.Split(capability, ".")
		var moved []string
		if t2.expiry != t1.expiry {
			moved = append(moved, strings.Join([]string{parts[0], strconv.FormatInt(t2.expiry, 10), parts[2], parts[3], parts[4]}, "."))
		}
		if t2.key.ID != t1.key.ID {
			moved = append(moved, strings.Join([]string{parts[0], parts[1], t2.key.ID, parts[3], parts[4]}, "."))
		}
		if t2.principal != t1.principal {
			moved = append(moved, strings.Join([]string{parts[0], parts[1], parts[2], base64.RawURLEncoding.EncodeToString([]byte(t2.principal)), parts[4]}, "."))
		}
		bindingOf1 := func(string) (string, error) { return t1.binding, nil }
		for _, c := range moved {
			if got, err := portproxy.VerifyCapabilityV2(keys, c, t2.atespace, t2.id, t2.port, now, bindingOf); err == nil {
				t.Fatalf("moved text %q of %q verified at T2 as %q", c, capability, got)
			}
			both := append([]portproxy.CapabilityKey{t1.key}, t2.key)
			if t2.key.ID == t1.key.ID {
				both = both[:1]
			}
			if got, err := portproxy.VerifyCapabilityV2(both, c, t1.atespace, t1.id, t1.port, now, func(p string) (string, error) {
				if p == t2.principal {
					return t2.binding, nil
				}
				return t1.binding, nil
			}); err == nil {
				t.Fatalf("moved text %q of %q verified at T1 as %q", c, capability, got)
			}
		}

		// T1's MAC in a text with bytes moved across one boundary of the
		// MAC input never verifies, with T1's secret under the text's key
		// id and now 1 s before the text's expiry.
		if ca82ShiftExpiry(strconv.FormatInt(t1.expiry, 10)) {
			if got, err := portproxy.VerifyCapabilityV2([]portproxy.CapabilityKey{t1.key}, capability, t1.atespace, t1.id, t1.port,
				time.Unix(t1.expiry-1, 0), bindingOf1); err != nil || got != t1.principal {
				t.Fatalf("%q 1 s before its expiry = %q, %v; want %q", capability, got, err, t1.principal)
			}
		}
		if f, ok := ca82Shift(t, t1); ok {
			forged := strings.Join([]string{"v2", strconv.FormatInt(f.expiry, 10), f.key.ID,
				base64.RawURLEncoding.EncodeToString([]byte(f.principal)), parts[4]}, ".")
			if got, err := portproxy.VerifyCapabilityV2([]portproxy.CapabilityKey{f.key}, forged, f.atespace, f.id, f.port,
				time.Unix(f.expiry-1, 0), func(string) (string, error) { return f.binding, nil }); err == nil {
				t.Fatalf("T1's MAC in %q at %+v verified as %q", forged, f, got)
			}
		}

		// v1 and v2 never verify as each other, with the static token
		// equal to T1's secret, at T1's target, and also when the MAC of
		// one is framed as the other.
		token := string(t1.key.Secret)
		v1 := portproxy.Capability(token, t1.atespace, t1.id, t1.port, time.Unix(t1.expiry, 0))
		if (portproxy.VerifyCapability(token, v1, t1.atespace, t1.id, t1.port, now) == nil) != ca82InWindow(t1.expiry, nowSec, nowNsec) {
			t.Fatalf("v1 %q at now %v: verification disagrees with the window", v1, now.Unix())
		}
		v1Parts := strings.Split(v1, ".")
		v1AsV2 := []string{v1, strings.Join([]string{"v2", parts[1], parts[2], parts[3], v1Parts[2]}, ".")}
		for _, c := range v1AsV2 {
			if got, err := portproxy.VerifyCapabilityV2([]portproxy.CapabilityKey{t1.key}, c, t1.atespace, t1.id, t1.port, now, bindingOf1); err == nil {
				t.Fatalf("v1 capability %q verified as v2 for %q", c, got)
			}
		}
		for _, c := range []string{capability, strings.Join([]string{"v1", parts[1], parts[4]}, ".")} {
			if portproxy.VerifyCapability(token, c, t1.atespace, t1.id, t1.port, now) == nil {
				t.Fatalf("v2 capability %q verified as v1", c)
			}
		}
		relabeled := strings.Join(append([]string{"v1"}, parts[1:]...), ".")
		if got, err := portproxy.VerifyCapabilityV2([]portproxy.CapabilityKey{t1.key}, relabeled, t1.atespace, t1.id, t1.port, now, bindingOf1); err == nil {
			t.Fatalf("v2 capability relabeled %q verified as v2 for %q", relabeled, got)
		}
		if portproxy.VerifyCapability(token, relabeled, t1.atespace, t1.id, t1.port, now) == nil {
			t.Fatalf("v2 capability relabeled %q verified as v1", relabeled)
		}
	})
}
