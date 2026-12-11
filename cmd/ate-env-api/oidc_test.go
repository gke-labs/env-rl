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
	"encoding/base64"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/internaltest/fakeoidc"
	"github.com/agent-substrate/env/internal/internaltest/testcerts"
	"github.com/agent-substrate/env/internal/portproxy"
	jose "github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// oidcAudience is the audience of the test OIDC provider.
const oidcAudience = "ate-env-api"

// oidcSubject is the sub of the test ID tokens.
const oidcSubject = "system:serviceaccount:rl:trainer"

// oidcConfigFile writes an -oidc-config-file with the provider "cluster"
// for iss, which trusts the issuer's certificate.
func oidcConfigFile(t *testing.T, iss *fakeoidc.Issuer) string {
	t.Helper()
	dir := t.TempDir()
	ca := testcerts.WriteFile(t, dir, "issuer-ca.pem", iss.PEM)
	return testcerts.WriteFile(t, dir, "oidc.yaml", fmt.Appendf(nil,
		"jwtProviders:\n- name: cluster\n  issuer: %s\n  audiences: [%s]\n  certificateAuthorityFile: %s\n", iss.URL, oidcAudience, ca))
}

// idClaims returns valid claims of iss for oidcAudience, which edit, when
// set, changes. A nil value removes a claim.
func idClaims(iss *fakeoidc.Issuer, edit map[string]any) map[string]any {
	now := time.Now()
	c := map[string]any{"iss": iss.URL, "aud": oidcAudience, "sub": oidcSubject, "iat": now.Unix(), "exp": now.Add(time.Hour).Unix()}
	for k, v := range edit {
		if v == nil {
			delete(c, k)
		} else {
			c[k] = v
		}
	}
	return c
}

// oidcAuth returns the OIDC authenticator of an -oidc-config-file for iss.
func oidcAuth(t *testing.T, iss *fakeoidc.Issuer) *apiservice.OIDCAuth {
	t.Helper()
	a, err := apiservice.NewOIDCAuthFromFile(oidcConfigFile(t, iss))
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// TestCA6OIDCPrincipal checks CA-6: through main with -oidc-config-file, an
// RS256 or ES256 ID token of the provider authenticates gRPC, MCP and the
// three port-proxy forms, and does not reach the daemon. The principal that
// the gRPC interceptors, the MCP wrapper and the port proxy's Authenticate
// give it is oidc:<provider>:<sub>.
func TestCA6OIDCPrincipal(t *testing.T) {
	if runAsMain() {
		return
	}
	iss := fakeoidc.New(t)
	m := startAuthMain(t, "-oidc-config-file="+oidcConfigFile(t, iss))
	for _, kid := range []string{fakeoidc.RSAKey, fakeoidc.ECKey} {
		tok := iss.Sign(t, kid, idClaims(iss, nil))
		checkRoutes(t, kid, callAuth(t, m.addr, m.tlsWith(t), map[string]string{"Authorization": "Bearer " + tok}), wantAll(codes.OK, http.StatusOK))
		checkRoutes(t, kid+", X-Env-Authorization", callAuth(t, m.addr, m.tlsWith(t), map[string]string{portproxy.EnvAuthorizationHeader: "Bearer " + tok}),
			map[string]string{"grpc": "Unauthenticated", "mcp": "401", "port proxy header form": "200", "port proxy path form": "200", "port proxy hostname form": "200", "healthz": "200"})
	}
	for _, v := range m.daemonSaw() {
		if v != "" {
			t.Errorf("the daemon got Authorization %q, want none", v)
		}
	}
	checkRoutes(t, "no token", callAuth(t, m.addr, m.tlsWith(t), nil), wantAll(codes.Unauthenticated, http.StatusUnauthorized))

	call, serverCA := principalServer(t, apiservice.NewAuthenticator(nil, false, oidcAuth(t, iss)), "")
	want := "oidc:cluster:" + oidcSubject
	for _, kid := range []string{fakeoidc.RSAKey, fakeoidc.ECKey} {
		for route, got := range call(clientTLS(serverCA), "Bearer "+iss.Sign(t, kid, idClaims(iss, nil))) {
			if got != want {
				t.Errorf("%s: principal of %s = %q, want %q", kid, route, got, want)
			}
		}
	}
}

// TestCA6OIDCRejects checks CA-6: a token with another issuer or audience,
// an expired token, a bad signature, a missing or empty sub, alg none or an
// HMAC algorithm gets Unauthenticated or 401 on each route. exp, nbf and
// iat hold with 60 s of skew.
func TestCA6OIDCRejects(t *testing.T) {
	iss := fakeoidc.New(t)
	other := fakeoidc.New(t)
	call, serverCA := principalServer(t, apiservice.NewAuthenticator(nil, false, oidcAuth(t, iss)), "")
	now := time.Now()
	sign := func(edit map[string]any) string { return iss.Sign(t, fakeoidc.RSAKey, idClaims(iss, edit)) }
	b64 := func(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }
	valid := sign(nil)
	parts := strings.Split(valid, ".")
	tampered := parts[0] + "." + b64(fmt.Sprintf(`{"iss":%q,"aud":%q,"sub":"admin","exp":%d}`, iss.URL, oidcAudience, now.Add(time.Hour).Unix())) + "." + parts[2]
	hmacSigner, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.HS256, Key: []byte("0123456789abcdef0123456789abcdef")},
		(&jose.SignerOptions{}).WithHeader(jose.HeaderKey("kid"), fakeoidc.RSAKey))
	if err != nil {
		t.Fatal(err)
	}
	hmac, err := jwt.Signed(hmacSigner).Claims(idClaims(iss, nil)).Serialize()
	if err != nil {
		t.Fatal(err)
	}
	none := b64(`{"alg":"none","typ":"JWT","kid":"`+fakeoidc.RSAKey+`"}`) + "." + parts[1] + "."
	iss.AddKey(t, "unpublished", jose.RS256, false)
	iss.AddKey(t, "rs384", jose.RS384, true)
	oversized := sign(map[string]any{"pad": strings.Repeat("a", 16<<10)})

	for name, tok := range map[string]string{
		"other issuer":            other.Sign(t, fakeoidc.RSAKey, idClaims(other, nil)),
		"issuer trailing slash":   sign(map[string]any{"iss": iss.URL + "/"}),
		"other audience":          sign(map[string]any{"aud": "other"}),
		"expired":                 sign(map[string]any{"exp": now.Add(-2 * time.Minute).Unix()}),
		"not yet valid":           sign(map[string]any{"nbf": now.Add(2 * time.Minute).Unix()}),
		"issued in future":        sign(map[string]any{"iat": now.Add(2 * time.Minute).Unix()}),
		"no exp":                  sign(map[string]any{"exp": nil}),
		"no sub":                  sign(map[string]any{"sub": nil}),
		"empty sub":               sign(map[string]any{"sub": ""}),
		"sub with newline":        sign(map[string]any{"sub": "a\nb"}),
		"sub with NUL":            sign(map[string]any{"sub": "a\x00b"}),
		"sub with ESC":            sign(map[string]any{"sub": "a\x1bb"}),
		"sub over 2048 bytes":     sign(map[string]any{"sub": strings.Repeat("a", 2049)}),
		"bad signature":           tampered,
		"unpublished key":         iss.Sign(t, "unpublished", idClaims(iss, nil)),
		"RS384 with provider key": iss.Sign(t, "rs384", idClaims(iss, nil)),
		"alg none":                none,
		"HS256":                   hmac,
		"oversized token":         oversized,
		"not a JWT":               "not-a-jwt",
		"empty claims":            strings.Join([]string{parts[0], b64(`{}`), parts[2]}, "."),
	} {
		for route, got := range call(clientTLS(serverCA), "Bearer "+tok) {
			want := "401"
			if route == "grpc" {
				want = codes.Unauthenticated.String()
			}
			if got != want {
				t.Errorf("%s: %s = %q, want %q", name, route, got, want)
			}
		}
	}
	want := "oidc:cluster:" + oidcSubject
	for name, tok := range map[string]string{
		"valid":                valid,
		"expired within skew":  sign(map[string]any{"exp": now.Add(-30 * time.Second).Unix()}),
		"nbf within skew":      sign(map[string]any{"nbf": now.Add(30 * time.Second).Unix()}),
		"iat within skew":      sign(map[string]any{"iat": now.Add(30 * time.Second).Unix()}),
		"audience in a list":   sign(map[string]any{"aud": []string{"other", oidcAudience}}),
		"lowercase scheme":     "", // set below: "bearer <valid>"
		"no iat, nbf in past":  sign(map[string]any{"iat": nil, "nbf": now.Add(-time.Minute).Unix()}),
		"ES256 with EC key id": iss.Sign(t, fakeoidc.ECKey, idClaims(iss, nil)),
	} {
		auth := "Bearer " + tok
		if name == "lowercase scheme" {
			auth = "bearer " + valid
		}
		for route, got := range call(clientTLS(serverCA), auth) {
			if got != want {
				t.Errorf("%s: principal of %s = %q, want %q", name, route, got, want)
			}
		}
	}
}

// TestCA13StaticTokenBeforeOIDC checks CA-13: the static token is compared
// before any OIDC verification. A static token that is also a valid ID
// token of the provider authenticates as token:static, and the issuer gets
// no request. Another ID token still authenticates with OIDC.
func TestCA13StaticTokenBeforeOIDC(t *testing.T) {
	iss := fakeoidc.New(t)
	tok := iss.Sign(t, fakeoidc.RSAKey, idClaims(iss, nil))
	static, err := apiservice.NewBearerAuth(tok)
	if err != nil {
		t.Fatal(err)
	}
	call, serverCA := principalServer(t, apiservice.NewAuthenticator(static, false, oidcAuth(t, iss)), "")
	for route, got := range call(clientTLS(serverCA), "Bearer "+tok) {
		if got != apiservice.PrincipalStaticToken {
			t.Errorf("principal of %s = %q, want %q", route, got, apiservice.PrincipalStaticToken)
		}
	}
	if d, j := iss.Requests(); d != 0 || j != 0 {
		t.Errorf("the issuer got %d discovery and %d JWKS requests for the static token, want none", d, j)
	}
	want := "oidc:cluster:other"
	for route, got := range call(clientTLS(serverCA), "Bearer "+iss.Sign(t, fakeoidc.RSAKey, idClaims(iss, map[string]any{"sub": "other"}))) {
		if got != want {
			t.Errorf("principal of %s = %q, want %q", route, got, want)
		}
	}

	// A static token file that cannot be read fails the request with an
	// internal error before OIDC, as it does without OIDC.
	tokenFile := testcerts.WriteFile(t, t.TempDir(), "token", []byte(staticToken+"\n"))
	fromFile, err := apiservice.NewBearerAuthFromFile(tokenFile)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(tokenFile); err != nil {
		t.Fatal(err)
	}
	authBad := apiservice.NewAuthenticator(fromFile, false, oidcAuth(t, iss))
	call, serverCA = principalServer(t, authBad, "")
	got := call(clientTLS(serverCA), "Bearer "+tok)
	if got["grpc"] != codes.Internal.String() || got["/mcp"] != "500" || got["/portproxy"] != "401" {
		t.Errorf("unreadable token file and an ID token = %v, want Internal, 500 and a refused port proxy", got)
	}
	if err := authBad.CheckForwardedAuthorization("Bearer " + tok); status.Code(err) != codes.Internal {
		t.Errorf("CheckForwardedAuthorization with unreadable token file = %v, want Internal", err)
	}
}

// TestCA27MainRefusesBadOIDCConfig checks CA-27 through main: an
// -oidc-config-file that is missing or fails the checks ends the process
// before it listens. TestCA27OIDCConfigValidation in internal/apiservice
// covers each check.
func TestCA27MainRefusesBadOIDCConfig(t *testing.T) {
	if runAsMain() {
		return
	}
	dir := t.TempDir()
	env := []string{"GO_ATE_ENV_API_NO_AUTHZ_POLICY_CHECK=1"}
	for name, path := range map[string]string{
		"missing":     dir + "/missing.yaml",
		"http issuer": testcerts.WriteFile(t, dir, "bad.yaml", []byte("jwtProviders:\n- {name: a, issuer: 'http://a', audiences: [x]}\n")),
	} {
		if out := exitMainEnv(t, env, "-listen=127.0.0.1:0", "-oidc-config-file="+path); !strings.Contains(out, "-oidc-config-file") {
			t.Errorf("%s: output lacks -oidc-config-file:\n%s", name, out)
		}
	}
}

// TestCA33OIDCNeedsPolicy checks CA-33: main with -oidc-config-file and
// without -authz-policy-file ends before it listens with an error that names
// both flags, and starts with -authz-policy-file enforcing gRPC bindings and
// CA-41's 403 on MCP and the port proxy.
func TestCA33OIDCNeedsPolicy(t *testing.T) {
	if runAsMain() {
		return
	}
	iss := fakeoidc.New(t)
	cfg := oidcConfigFile(t, iss)
	out := exitMain(t, "-listen=127.0.0.1:0", "-oidc-config-file="+cfg)
	for _, want := range []string{"-oidc-config-file", "-authz-policy-file"} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
	policy := "bindings:\n- members: [oidc:cluster:" + oidcSubject + "]\n  atespaces: [ate-env]\n"
	m := startAuthMainWithPolicy(t, policy, "-oidc-config-file="+cfg)
	boundTok := iss.Sign(t, fakeoidc.RSAKey, idClaims(iss, nil))
	checkRoutes(t, "bound OIDC with policy", callAuth(t, m.addr, m.tlsWith(t), map[string]string{"Authorization": "Bearer " + boundTok}),
		map[string]string{"grpc": "OK", "mcp": "403", "port proxy header form": "403", "port proxy path form": "403", "port proxy hostname form": "403", "healthz": "200"})
	unboundTok := iss.Sign(t, fakeoidc.RSAKey, idClaims(iss, map[string]any{"sub": "other"}))
	checkRoutes(t, "unbound OIDC with policy", callAuth(t, m.addr, m.tlsWith(t), map[string]string{"Authorization": "Bearer " + unboundTok}),
		map[string]string{"grpc": "PermissionDenied", "mcp": "403", "port proxy header form": "403", "port proxy path form": "403", "port proxy hostname form": "403", "healthz": "200"})
}

// startOIDCPortProxy starts main with -oidc-config-file for a new issuer,
// the static token and client CAs.
func startOIDCPortProxy(t *testing.T) (*mtlsMain, *fakeoidc.Issuer) {
	t.Helper()
	iss := fakeoidc.New(t)
	clientCA := testcerts.NewAuthority(t, "client CA")
	dir := t.TempDir()
	m := startAuthMain(t,
		"-oidc-config-file="+oidcConfigFile(t, iss),
		"-auth-token-file="+testcerts.WriteFile(t, dir, "token", []byte(staticToken+"\n")),
		"-tls-client-ca-file="+testcerts.WriteFile(t, dir, "client-ca.pem", clientCA.PEM))
	m.clientCA = clientCA
	return m, iss
}

// TestCA35PortProxyForwardedOIDCTokenRefused checks CA-35: the port proxy
// answers 401 when an Authorization it would forward is a JWT whose iss is
// the provider's issuer and whose aud holds one of its audiences, with no
// signature check, next to X-Env-Authorization or a client certificate, and
// the daemon gets no request.
func TestCA35PortProxyForwardedOIDCTokenRefused(t *testing.T) {
	if runAsMain() {
		return
	}
	m, iss := startOIDCPortProxy(t)
	iss.AddKey(t, "unpublished", jose.RS256, false)
	valid := iss.Sign(t, fakeoidc.RSAKey, idClaims(iss, nil))
	for name, v := range map[string]string{
		"Bearer":           "Bearer " + valid,
		"bare":             valid,
		"in a list":        "Basic eDp5, Bearer " + valid,
		"audience list":    "Bearer " + iss.Sign(t, fakeoidc.RSAKey, idClaims(iss, map[string]any{"aud": []string{"x", oidcAudience}})),
		"expired":          "Bearer " + iss.Sign(t, fakeoidc.RSAKey, idClaims(iss, map[string]any{"exp": time.Now().Add(-time.Hour).Unix()})),
		"unpublished key":  "Bearer " + iss.Sign(t, "unpublished", idClaims(iss, nil)),
		"HS256 look-alike": "Bearer " + strings.Join([]string{base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256"}`)), strings.Split(valid, ".")[1], "c2ln"}, "."),
	} {
		for cred, header := range map[string]map[string]string{
			"X-Env-Authorization": {portproxy.EnvAuthorizationHeader: "Bearer " + staticToken, "Authorization": v},
			"client certificate":  {"Authorization": v},
		} {
			cfg := m.tlsWith(t)
			if cred == "client certificate" {
				cfg = m.tlsWith(t, m.clientCA.ClientBundle(t, trainerID))
			}
			got := callAuth(t, m.addr, cfg, header)
			for _, r := range authRoutes[2:5] {
				if got[r] != "401" {
					t.Errorf("%s, %s: %s = %s, want 401", name, cred, r, got[r])
				}
			}
		}
	}
	if seen := m.daemonSaw(); len(seen) != 0 {
		t.Errorf("the daemon got %q, want no request", seen)
	}
}

// TestCA35PortProxyForwardsDaemonToken checks CA-35: an Authorization with
// a JWT of another issuer or audience, or a value that is not a JWT,
// reaches the daemon unchanged, next to X-Env-Authorization or a client
// certificate.
func TestCA35PortProxyForwardsDaemonToken(t *testing.T) {
	if runAsMain() {
		return
	}
	m, iss := startOIDCPortProxy(t)
	other := fakeoidc.New(t)
	for name, v := range map[string]string{
		"other issuer":   "Bearer " + other.Sign(t, fakeoidc.RSAKey, idClaims(other, nil)),
		"other audience": "Bearer " + iss.Sign(t, fakeoidc.RSAKey, idClaims(iss, map[string]any{"aud": "daemon"})),
		"not a JWT":      "Bearer daemon-token",
		"two dots":       "Bearer a.b.c",
	} {
		for cred, header := range map[string]map[string]string{
			"X-Env-Authorization": {portproxy.EnvAuthorizationHeader: "Bearer " + staticToken, "Authorization": v},
			"client certificate":  {"Authorization": v},
		} {
			cfg := m.tlsWith(t)
			if cred == "client certificate" {
				cfg = m.tlsWith(t, m.clientCA.ClientBundle(t, trainerID))
			}
			before := len(m.daemonSaw())
			got := callAuth(t, m.addr, cfg, header)
			for _, r := range authRoutes[2:5] {
				if got[r] != "200" {
					t.Errorf("%s, %s: %s = %s, want 200", name, cred, r, got[r])
				}
			}
			for _, s := range m.daemonSaw()[before:] {
				if s != v {
					t.Errorf("%s, %s: the daemon got Authorization %q, want %q", name, cred, s, v)
				}
			}
		}
	}
}
