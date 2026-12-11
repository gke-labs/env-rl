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
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/internaltest/fakeoidc"
	"github.com/agent-substrate/env/internal/internaltest/testcerts"
)

// testSubject is the sub of the test tokens.
const testSubject = "system:serviceaccount:rl:trainer"

// fakeClock is the clock of an OIDCAuth under test.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// oidcTest is an OIDCAuth with one provider, "cluster", for an issuer.
type oidcTest struct {
	auth   *OIDCAuth
	clock  *fakeClock
	issuer *fakeoidc.Issuer
	caFile string
}

// newOIDCTest returns an OIDCAuth for a new issuer, whose provider trusts
// the issuer's certificate through certificateAuthorityFile. edit, when set,
// changes the provider first.
func newOIDCTest(t *testing.T, edit func(*oidcProviderConfig)) *oidcTest {
	t.Helper()
	iss := fakeoidc.New(t)
	caFile := testcerts.WriteFile(t, t.TempDir(), "issuer-ca.pem", iss.PEM)
	p := oidcProviderConfig{Name: "cluster", Issuer: iss.URL, Audiences: []string{"ate-env-api"}, CertificateAuthorityFile: caFile}
	if edit != nil {
		edit(&p)
	}
	clock := &fakeClock{t: time.Now()}
	return &oidcTest{
		auth:   newOIDCAuth(&oidcConfig{JWTProviders: []oidcProviderConfig{p}}, clock.now),
		clock:  clock,
		issuer: iss,
		caFile: caFile,
	}
}

// token returns a token of the issuer for ate-env-api, valid for an hour
// at the test clock, signed with the key kid.
func (o *oidcTest) token(t *testing.T, kid string) string {
	t.Helper()
	now := o.clock.now()
	return o.issuer.Sign(t, kid, map[string]any{
		"iss": o.issuer.URL, "aud": "ate-env-api", "sub": testSubject,
		"iat": now.Unix(), "exp": now.Add(time.Hour).Unix(),
	})
}

// settle waits until no key refresh runs. A token whose keys still serve
// starts the hourly refresh without waiting for it.
func (o *oidcTest) settle(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		busy := false
		for _, p := range o.auth.providers {
			p.mu.Lock()
			busy = busy || p.inflight != nil
			p.mu.Unlock()
		}
		if !busy {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("a key refresh still runs after 15s")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// wantPass verifies a token of kid and fails the test unless it passes.
func (o *oidcTest) wantPass(t *testing.T, what, kid string) {
	t.Helper()
	p, reason := o.auth.verify(context.Background(), o.token(t, kid))
	if want := "oidc:cluster:" + testSubject; p != want || reason != "" {
		t.Fatalf("%s: verify = %q, %q; want %q", what, p, reason, want)
	}
}

// wantRefused verifies a token of kid and fails the test unless it is
// refused with a reason that holds want.
func (o *oidcTest) wantRefused(t *testing.T, what, kid, want string) {
	t.Helper()
	p, reason := o.auth.verify(context.Background(), o.token(t, kid))
	if p != "" || !strings.Contains(reason, want) {
		t.Fatalf("%s: verify = %q, %q; want a refusal with %q", what, p, reason, want)
	}
}

// TestCA23OIDCDiscoveryChecks checks CA-23: a discovery document whose
// issuer differs from the provider's, or whose jwks_uri is not https, fails
// the provider's tokens, and a document that is right again lets them in.
func TestCA23OIDCDiscoveryChecks(t *testing.T) {
	for name, doc := range map[string][2]string{
		"other issuer":      {"https://other.example.com", ""},
		"issuer + slash":    {"", ""}, // set below to the issuer with a trailing slash
		"http jwks_uri":     {"", ""}, // set below to a live plaintext server serving the issuer's keys
		"relative jwks_uri": {"", "/jwks"},
		"redirected JWKS":   {"", "moved"},
		"jwks_uri userinfo": {"", "userinfo"},
	} {
		t.Run(name, func(t *testing.T) {
			var plaintextHits atomic.Int32
			var edit func(*oidcProviderConfig)
			if name == "http jwks_uri" {
				tokFile := testcerts.WriteFile(t, t.TempDir(), "token", []byte("discovery-secret\n"))
				edit = func(p *oidcProviderConfig) { p.DiscoveryTokenFile = tokFile }
			}
			o := newOIDCTest(t, edit)
			switch name {
			case "issuer + slash":
				doc[0] = o.issuer.URL + "/"
			case "http jwks_uri":
				// Serve the issuer's real keys over plaintext so dropping the
				// https check both hits this server and verifies the token.
				plaintextJWKS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					plaintextHits.Add(1)
					w.Write(o.issuer.JWKSJSON())
				}))
				defer plaintextJWKS.Close()
				doc[1] = plaintextJWKS.URL + "/jwks"
			case "redirected JWKS":
				doc[1] = o.issuer.URL + "/moved"
			case "jwks_uri userinfo":
				doc[1] = strings.Replace(o.issuer.URL, "https://", "https://u:p@", 1) + "/jwks"
			}
			o.issuer.SetDocument(doc[0], doc[1])
			o.wantRefused(t, "bad document", fakeoidc.RSAKey, "no keys yet")
			if _, jwks := o.issuer.Requests(); jwks != 0 {
				t.Errorf("JWKS requests after a bad document = %d, want 0", jwks)
			}
			if name == "http jwks_uri" && plaintextHits.Load() != 0 {
				t.Errorf("plaintext JWKS server got %d request(s), want 0", plaintextHits.Load())
			}
			o.issuer.SetDocument("", "")
			o.clock.advance(time.Minute)
			o.wantPass(t, "good document", fakeoidc.RSAKey)
		})
	}
}

// TestCA23OIDCFetchLimits checks the 1 MiB body limit, the 10 s fetch timeout,
// and the bearer size cap before base64/JSON parsing.
func TestCA23OIDCFetchLimits(t *testing.T) {
	// 1. Oversized discovery response (> 1 MiB) is refused even when its
	// issuer matches and jwks_uri points at the valid keys.
	const oneMiB = 1 << 20
	o := newOIDCTest(t, nil)
	var bigURL string
	bigSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/.well-known/openid-configuration") {
			w.Write([]byte(`{"issuer":"` + bigURL + `","jwks_uri":"` + o.issuer.URL + `/jwks","pad":"` + strings.Repeat("a", oneMiB) + `"}`))
			return
		}
		// Valid JWKS holding the issuer's real key, padded past 1 MiB.
		jwks := strings.TrimSuffix(string(o.issuer.JWKSJSON()), "}")
		w.Write([]byte(jwks + `,"pad":"` + strings.Repeat("a", oneMiB) + `"}`))
	}))
	defer bigSrv.Close()
	bigURL = bigSrv.URL
	bigPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: bigSrv.Certificate().Raw})
	bothCA := testcerts.WriteFile(t, t.TempDir(), "ca.pem", append(append([]byte(nil), o.issuer.PEM...), bigPEM...))
	bigAuth := newOIDCAuth(&oidcConfig{JWTProviders: []oidcProviderConfig{{
		Name: "big", Issuer: bigSrv.URL, Audiences: []string{"ate-env-api"}, CertificateAuthorityFile: bothCA,
	}}}, o.clock.now)
	bigTok := o.issuer.Sign(t, fakeoidc.RSAKey, map[string]any{
		"iss": bigSrv.URL, "aud": "ate-env-api", "sub": testSubject,
		"iat": o.clock.now().Unix(), "exp": o.clock.now().Add(time.Hour).Unix(),
	})
	if p, _ := bigAuth.verify(context.Background(), bigTok); p != "" {
		t.Errorf("oversized discovery verified as %q, want refusal", p)
	}

	// 2. Oversized JWKS (> 1 MiB) from a valid discovery document is refused
	// even when it holds the valid signing key.
	o.issuer.SetDocument("", bigSrv.URL+"/jwks")
	o.auth = newOIDCAuth(&oidcConfig{JWTProviders: []oidcProviderConfig{{
		Name: "cluster", Issuer: o.issuer.URL, Audiences: []string{"ate-env-api"}, CertificateAuthorityFile: bothCA,
	}}}, o.clock.now)
	o.wantRefused(t, "oversized JWKS", fakeoidc.RSAKey, "no keys yet")

	// 3. Default fetch timeout is 10 s and bounds a slow discovery response.
	release := make(chan struct{})
	defer close(release)
	var slowHits atomic.Int32
	canceled := make(chan struct{}, 1)
	slowSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		slowHits.Add(1)
		select {
		case <-release:
		case <-r.Context().Done():
			select {
			case canceled <- struct{}{}:
			default:
			}
		}
	}))
	defer slowSrv.Close()
	slowCA := testcerts.WriteFile(t, t.TempDir(), "slow-ca.pem", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: slowSrv.Certificate().Raw}))
	slowAuth := newOIDCAuth(&oidcConfig{JWTProviders: []oidcProviderConfig{{
		Name: "slow", Issuer: slowSrv.URL, Audiences: []string{"ate-env-api"}, CertificateAuthorityFile: slowCA,
	}}}, o.clock.now)
	if got := slowAuth.providers[slowSrv.URL].fetchTimeout; got != 10*time.Second {
		t.Fatalf("default fetchTimeout = %s, want 10s", got)
	}
	slowAuth.providers[slowSrv.URL].fetchTimeout = 50 * time.Millisecond
	start := time.Now()
	if p, _ := slowAuth.verify(context.Background(), o.issuer.Sign(t, fakeoidc.RSAKey, map[string]any{
		"iss": slowSrv.URL, "aud": "ate-env-api", "sub": testSubject,
		"iat": o.clock.now().Unix(), "exp": o.clock.now().Add(time.Hour).Unix(),
	})); p != "" {
		t.Errorf("timed-out discovery verified as %q, want refusal", p)
	}
	if slowHits.Load() != 1 {
		t.Errorf("slow discovery hits = %d, want 1", slowHits.Load())
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("fetch timeout took %s, want ~50ms", d)
	}
	select {
	case <-canceled:
	case <-time.After(time.Second):
		t.Error("slow server request context was not canceled by fetch timeout")
	}

	// 4. Validly signed oversized tokens (> 16 KiB) are refused before parsing
	// in both verify and isProviderToken.
	const sixteenKiB = 16 << 10
	o2 := newOIDCTest(t, nil)
	o2.wantPass(t, "warm keys", fakeoidc.RSAKey)
	oversized := o2.issuer.Sign(t, fakeoidc.RSAKey, map[string]any{
		"iss": o2.issuer.URL, "aud": "ate-env-api", "sub": testSubject,
		"iat": o2.clock.now().Unix(), "exp": o2.clock.now().Add(time.Hour).Unix(),
		"pad": strings.Repeat("a", sixteenKiB),
	})
	if len(oversized) <= sixteenKiB {
		t.Fatalf("oversized token len = %d, want > %d", len(oversized), sixteenKiB)
	}
	if p, reason := o2.auth.verify(context.Background(), oversized); p != "" || !strings.Contains(reason, "size limit") {
		t.Errorf("verify(oversized) = (%q, %q), want refusal with size limit", p, reason)
	}
	if o2.auth.isProviderToken("Bearer " + oversized) {
		t.Error("isProviderToken accepted a validly signed oversized token")
	}
}

// TestCA24OIDCDiscoveryTokenReload checks CA-24: with discoveryTokenFile,
// each discovery and JWKS request reads the token file again and sends it
// as a bearer, and reads certificateAuthorityFile again and trusts only
// that CA.
func TestCA24OIDCDiscoveryTokenReload(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "token")
	write := func(path string, b []byte) {
		t.Helper()
		if err := os.WriteFile(path, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(tokenFile, []byte("t1\n"))
	o := newOIDCTest(t, func(p *oidcProviderConfig) { p.DiscoveryTokenFile = tokenFile })
	o.wantPass(t, "first token", fakeoidc.RSAKey)
	write(tokenFile, []byte("t2\n"))
	o.clock.advance(time.Hour)
	o.wantPass(t, "after an hour", fakeoidc.RSAKey)
	o.settle(t)
	got := o.issuer.Authorizations()
	want := []string{"Bearer t1", "Bearer t1", "Bearer t2", "Bearer t2"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("Authorization of the issuer's requests = %q, want %q", got, want)
	}

	// Another CA in the file: the handshake fails, no request reaches the
	// issuer, and the last keys still verify.
	write(o.caFile, testcerts.NewAuthority(t, "other CA").PEM)
	o.clock.advance(time.Hour)
	o.wantPass(t, "kept keys", fakeoidc.RSAKey)
	o.settle(t)
	if d, j := o.issuer.Requests(); d != 2 || j != 2 {
		t.Fatalf("requests with another CA = %d discovery, %d JWKS; want 2 and 2", d, j)
	}
	write(o.caFile, o.issuer.PEM)
	o.clock.advance(time.Minute)
	o.wantPass(t, "issuer CA again", fakeoidc.RSAKey)
	o.settle(t)
	if d, j := o.issuer.Requests(); d != 3 || j != 3 {
		t.Fatalf("requests with the issuer's CA again = %d discovery, %d JWKS; want 3 and 3", d, j)
	}

	// Without certificateAuthorityFile the system roots apply, which do not
	// hold the test issuer's certificate.
	o = newOIDCTest(t, func(p *oidcProviderConfig) { p.CertificateAuthorityFile = "" })
	o.wantRefused(t, "system roots", fakeoidc.RSAKey, "no keys yet")
}

// TestCA25OIDCKeyRotation checks CA-25: a token with an unknown kid
// refreshes the keys at most once per minute per provider, concurrent
// requests share one refresh, and the keys refresh after an hour.
func TestCA25OIDCKeyRotation(t *testing.T) {
	o := newOIDCTest(t, nil)
	o.wantPass(t, "first key", fakeoidc.RSAKey)
	if _, j := o.issuer.Requests(); j != 1 {
		t.Fatalf("JWKS requests = %d, want 1", j)
	}

	o.issuer.AddKey(t, "rsa-2", "RS256", true)
	o.wantRefused(t, "new kid within a minute", "rsa-2", "kid")
	if _, j := o.issuer.Requests(); j != 1 {
		t.Fatalf("JWKS requests after an unknown kid within a minute = %d, want 1", j)
	}
	o.clock.advance(time.Minute)
	o.wantPass(t, "new kid after a minute", "rsa-2")
	if _, j := o.issuer.Requests(); j != 2 {
		t.Fatalf("JWKS requests = %d, want 2", j)
	}

	// Concurrent tokens with a new kid share one refresh.
	o.issuer.AddKey(t, "rsa-3", "RS256", true)
	o.clock.advance(time.Minute)
	release := o.issuer.HoldJWKS()
	var wg sync.WaitGroup
	errs := make(chan string, 20)
	for range 20 {
		wg.Go(func() {
			if p, reason := o.auth.verify(context.Background(), o.token(t, "rsa-3")); p == "" {
				errs <- reason
			}
		})
	}
	time.Sleep(200 * time.Millisecond)
	release()
	wg.Wait()
	close(errs)
	for reason := range errs {
		t.Errorf("concurrent token refused: %s", reason)
	}
	if _, j := o.issuer.Requests(); j != 3 {
		t.Fatalf("JWKS requests after 20 concurrent tokens = %d, want 3", j)
	}

	// Keys an hour old refresh on the next token, which the old keys
	// serve without waiting for the refresh.
	o.clock.advance(time.Hour)
	release = o.issuer.HoldJWKS()
	start := time.Now()
	o.wantPass(t, "after an hour, JWKS held", fakeoidc.RSAKey)
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("a token with a known kid waited %s for the hourly refresh", d)
	}
	release()
	o.settle(t)
	if _, j := o.issuer.Requests(); j != 4 {
		t.Fatalf("JWKS requests after an hour = %d, want 4", j)
	}
}

// TestCA6OIDCSkipsUnknownJWKSKeys checks CA-6: a JWKS key of a type or
// curve the verifier does not know, or an HMAC key, is skipped, and the
// other keys still verify tokens.
func TestCA6OIDCSkipsUnknownJWKSKeys(t *testing.T) {
	o := newOIDCTest(t, nil)
	o.issuer.AddRawKey(`{"kty":"OKP","crv":"X25519","x":"hSDwCYkwp1R0i33ctD73Wg2_Og0mOBr066SpjqqbTmo","kid":"x"}`)
	o.issuer.AddRawKey(`{"kty":"EC","crv":"secp256k1","x":"AAAA","y":"AAAA","kid":"k"}`)
	o.issuer.AddRawKey(`{"kty":"oct","k":"c2VjcmV0","kid":"` + fakeoidc.RSAKey + `"}`)
	o.wantPass(t, "RSA key next to unknown keys", fakeoidc.RSAKey)
	o.wantPass(t, "EC key next to unknown keys", fakeoidc.ECKey)
}

// TestCA26OIDCRefreshFailureKeepsKeys checks CA-26: a refresh that fails
// keeps the last keys, and an issuer that is down at start lets its tokens
// in once discovery works.
func TestCA26OIDCRefreshFailureKeepsKeys(t *testing.T) {
	o := newOIDCTest(t, nil)
	o.issuer.SetFailing(true)
	o.wantRefused(t, "issuer down at start", fakeoidc.RSAKey, "no keys yet")
	o.issuer.SetFailing(false)
	o.wantRefused(t, "retry within a minute", fakeoidc.RSAKey, "no keys yet")
	o.clock.advance(time.Minute)
	o.wantPass(t, "issuer up", fakeoidc.RSAKey)

	o.issuer.SetFailing(true)
	o.clock.advance(time.Hour)
	o.wantPass(t, "refresh failed after an hour", fakeoidc.RSAKey)
	o.settle(t)
	o.clock.advance(24*time.Hour - time.Hour - 2*time.Minute)
	o.wantPass(t, "refresh failed, keys 23h59m old", fakeoidc.RSAKey)
}

// TestCA26OIDCKeysExpireAfter24Hours checks CA-26: after 24 hours without
// a refresh that works, the provider's tokens fail, until a refresh works.
func TestCA26OIDCKeysExpireAfter24Hours(t *testing.T) {
	o := newOIDCTest(t, nil)
	o.wantPass(t, "fresh keys", fakeoidc.RSAKey)
	o.issuer.SetFailing(true)
	o.clock.advance(24 * time.Hour)
	o.wantRefused(t, "keys 24h old", fakeoidc.RSAKey, "older than 24 hours")
	o.issuer.SetFailing(false)
	o.clock.advance(time.Minute)
	o.wantPass(t, "refresh works again", fakeoidc.RSAKey)
}

// TestCA27OIDCConfigValidation checks CA-27: a config file with an unknown
// field, a duplicate name or issuer, a name with ':' or '*', a non-https
// issuer, no audiences, or discoveryTokenFile without
// certificateAuthorityFile is refused.
func TestCA27OIDCConfigValidation(t *testing.T) {
	const good = `jwtProviders:
- name: cluster
  issuer: https://container.googleapis.com/v1/projects/p/locations/l/clusters/c
  audiences: [ate-env-api]
  certificateAuthorityFile: /ca.crt
  discoveryTokenFile: /token
- name: google
  issuer: https://accounts.google.com
  audiences: [https://ate-env-api.example.com]
`
	if _, err := parseOIDCConfig([]byte(good)); err != nil {
		t.Fatalf("good config: %v", err)
	}
	for name, tc := range map[string]struct{ yaml, want string }{
		"empty":                  {``, "at least one provider"},
		"no providers":           {`jwtProviders: []`, "at least one provider"},
		"unknown top field":      {"jwtProviders: []\nextra: 1", "unknown field"},
		"unknown provider field": {"jwtProviders:\n- {name: a, issuer: 'https://a', audiences: [x], claims: {}}", "unknown field"},
		"case-wrong top field":   {"jwtproviders:\n- {name: a, issuer: 'https://a', audiences: [x]}", "unknown field"},
		"case-wrong name field":  {"jwtProviders:\n- {name: a, Name: b, issuer: 'https://a', audiences: [x]}", "unknown field"},
		"second YAML document":   {"jwtProviders:\n- {name: a, issuer: 'https://a', audiences: [x]}\n---\njwtProviders: []\n", "more than one YAML document"},
		"no name":                {"jwtProviders:\n- {issuer: 'https://a', audiences: [x]}", "name is required"},
		"colon in name":          {"jwtProviders:\n- {name: 'a:b', issuer: 'https://a', audiences: [x]}", "letters, digits"},
		"star in name":           {"jwtProviders:\n- {name: 'a*', issuer: 'https://a', audiences: [x]}", "letters, digits"},
		"slash in name":          {"jwtProviders:\n- {name: 'a/b', issuer: 'https://a', audiences: [x]}", "letters, digits"},
		"space in name":          {"jwtProviders:\n- {name: 'a b', issuer: 'https://a', audiences: [x]}", "letters, digits"},
		"duplicate name":         {"jwtProviders:\n- {name: a, issuer: 'https://a', audiences: [x]}\n- {name: a, issuer: 'https://b', audiences: [x]}", "not unique"},
		"duplicate issuer":       {"jwtProviders:\n- {name: a, issuer: 'https://a', audiences: [x]}\n- {name: b, issuer: 'https://a', audiences: [x]}", "not unique"},
		"http issuer":            {"jwtProviders:\n- {name: a, issuer: 'http://a', audiences: [x]}", "https URL"},
		"issuer without host":    {"jwtProviders:\n- {name: a, issuer: 'https:///p', audiences: [x]}", "https URL"},
		"issuer with query":      {"jwtProviders:\n- {name: a, issuer: 'https://a?x=1', audiences: [x]}", "https URL"},
		"issuer with fragment":   {"jwtProviders:\n- {name: a, issuer: 'https://a#f', audiences: [x]}", "https URL"},
		"issuer empty fragment":  {"jwtProviders:\n- {name: a, issuer: 'https://a/p#', audiences: [x]}", "https URL"},
		"issuer with user":       {"jwtProviders:\n- {name: a, issuer: 'https://u@a', audiences: [x]}", "https URL"},
		"no audiences":           {"jwtProviders:\n- {name: a, issuer: 'https://a'}", "at least one audience"},
		"empty audience":         {"jwtProviders:\n- {name: a, issuer: 'https://a', audiences: ['']}", "empty audience"},
		"token without CA":       {"jwtProviders:\n- {name: a, issuer: 'https://a', audiences: [x], discoveryTokenFile: /t}", "needs certificateAuthorityFile"},
	} {
		if _, err := parseOIDCConfig([]byte(tc.yaml)); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want %q", name, err, tc.want)
		}
	}
	if _, err := parseOIDCConfig([]byte("---\njwtProviders:\n- {name: cluster.1_a-b, issuer: 'https://a', audiences: [x]}\n")); err != nil {
		t.Errorf("valid config with leading ---: %v", err)
	}
	if _, err := NewOIDCAuthFromFile(filepath.Join(t.TempDir(), "missing.yaml")); err == nil {
		t.Errorf("missing file: no error")
	}
}
