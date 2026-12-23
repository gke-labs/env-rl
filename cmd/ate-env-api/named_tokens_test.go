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
	"context"
	"crypto/tls"
	"fmt"
	"log"
	"net"
	"net/http"
	"strings"
	"testing"

	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/internaltest/testcerts"
	"github.com/agent-substrate/env/internal/portproxy"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// The named tokens of the tests.
const (
	aliceToken = "alice-token-0123456789"
	bobToken   = "bob-token-0123456789ab"
)

// namedTokensPolicy binds token:alice to ate-env, the atespace of env1, and
// token:bob to team-b.
const namedTokensPolicy = `bindings:
  - members: [token:alice]
    atespaces: [ate-env]
  - members: [token:bob]
    atespaces: [team-b]
`

// writeNamedTokens writes an -auth-tokens-file with alice and bob.
func writeNamedTokens(t *testing.T) string {
	t.Helper()
	return testcerts.WriteFile(t, t.TempDir(), "tokens", []byte("# test callers\nalice: "+aliceToken+"\nbob: "+bobToken+"\n"))
}

// namedTokens loads writeNamedTokens.
func namedTokens(t *testing.T) *apiservice.NamedTokens {
	t.Helper()
	n, err := apiservice.NewNamedTokensFromFile(writeNamedTokens(t), log.Printf)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// TestCA44MainRefusesBadTokensFile checks CA-44 through main: an
// -auth-tokens-file that fails the checks, or is missing, ends the process
// before it listens, with an error that names the flag and the line and no
// token.
func TestCA44MainRefusesBadTokensFile(t *testing.T) {
	if runAsMain() {
		return
	}
	dir := t.TempDir()
	bad := testcerts.WriteFile(t, dir, "tokens", []byte("alice: "+aliceToken+"\nalice: "+bobToken+"\n"))
	out := exitMain(t, "-listen=127.0.0.1:0", "-auth-tokens-file="+bad)
	for _, want := range []string{"-auth-tokens-file", "line 2"} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, aliceToken) || strings.Contains(out, bobToken) {
		t.Errorf("output names a token:\n%s", out)
	}
	if out := exitMain(t, "-listen=127.0.0.1:0", "-auth-tokens-file="+dir+"/missing"); !strings.Contains(out, "-auth-tokens-file") {
		t.Errorf("a missing file: output lacks -auth-tokens-file:\n%s", out)
	}
}

// TestCA45NamedTokenPrincipal checks CA-45: a named token in Authorization
// (gRPC, MCP) or X-Env-Authorization (port proxy) authenticates as
// token:<name>, alone and next to the static token, which stays
// token:static. An unknown token gets Unauthenticated or 401. Through main,
// a named token passes each route and an unknown one gets 401 on each.
func TestCA45NamedTokenPrincipal(t *testing.T) {
	if runAsMain() {
		return
	}
	static, err := apiservice.NewBearerAuth(staticToken)
	if err != nil {
		t.Fatal(err)
	}
	named := namedTokens(t)
	for name, auth := range map[string]*apiservice.Authenticator{
		"named only":       apiservice.NewAuthenticator(nil, named, false, nil, nil),
		"static and named": apiservice.NewAuthenticator(static, named, false, nil, nil),
	} {
		call, serverCA := principalServer(t, auth, "")
		for token, want := range map[string]string{aliceToken: "token:alice", bobToken: "token:bob"} {
			for route, got := range call(clientTLS(serverCA), "Bearer "+token) {
				if got != want {
					t.Errorf("%s: principal of %s = %q, want %q", name, route, got, want)
				}
			}
		}
		for route, got := range call(clientTLS(serverCA), "Bearer "+aliceToken+"x") {
			if got != codes.Unauthenticated.String() && got != "401" {
				t.Errorf("%s: %s with an unknown token = %q, want Unauthenticated or 401", name, route, got)
			}
		}
		if name == "static and named" {
			for route, got := range call(clientTLS(serverCA), "Bearer "+staticToken) {
				if got != apiservice.PrincipalStaticToken {
					t.Errorf("%s: principal of %s with the static token = %q, want token:static", name, route, got)
				}
			}
		}
	}

	m := startAuthMainWithPolicy(t, "", "-auth-tokens-file="+writeNamedTokens(t))
	checkRoutes(t, "a named token", callAuth(t, m.addr, m.tlsWith(t), map[string]string{"Authorization": "Bearer " + aliceToken}), wantAll(codes.OK, http.StatusOK))
	checkRoutes(t, "an unknown token", callAuth(t, m.addr, m.tlsWith(t), map[string]string{"Authorization": "Bearer " + aliceToken + "x"}), wantAll(codes.Unauthenticated, http.StatusUnauthorized))
	checkRoutes(t, "no credential", callAuth(t, m.addr, m.tlsWith(t), nil), wantAll(codes.Unauthenticated, http.StatusUnauthorized))
}

// TestCA45SpanEnduserID checks CA-45: with tracing, the server span of a
// gRPC call with a named token carries token:<name> as enduser.id, and no
// attribute holds the token.
func TestCA45SpanEnduserID(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(prev) })

	srv := grpc.NewServer(grpcServerOptions(apiservice.NewAuthenticator(nil, namedTokens(t), false, nil, nil), nil, nil, true)...)
	ateenvv1alpha.RegisterEnvironmentServiceServer(srv, stubEnvironments{})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve(lis)
	defer srv.Stop()
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+bobToken)
	if _, err := ateenvv1alpha.NewEnvironmentServiceClient(conn).GetEnvironment(ctx, &ateenvv1alpha.GetEnvironmentRequest{Id: "e1"}); err != nil {
		t.Fatal(err)
	}
	conn.Close()
	srv.Stop()
	var got []string
	for _, s := range rec.Ended() {
		if s.SpanKind().String() != "server" {
			continue
		}
		for _, a := range s.Attributes() {
			if strings.Contains(a.Value.Emit(), bobToken) {
				t.Errorf("attribute %s holds the token", a.Key)
			}
			if a.Key == "enduser.id" {
				got = append(got, a.Value.AsString())
			}
		}
	}
	if len(got) != 1 || got[0] != "token:bob" {
		t.Errorf("enduser.id = %q, want [token:bob]", got)
	}
}

// TestCA45CertAndNamedTokenRefused checks CA-45 with CA-14: a request with a
// client certificate and a named token, in Authorization on gRPC and MCP or
// in X-Env-Authorization on the port proxy, gets Unauthenticated or 401, and
// the daemon gets nothing.
func TestCA45CertAndNamedTokenRefused(t *testing.T) {
	if runAsMain() {
		return
	}
	policy := `bindings:
  - members: ["mtls:` + trainerID + `", token:alice]
    atespaces: [ate-env]
`
	m := startMTLSMainWithPolicy(t, false, policy, "-auth-tokens-file="+writeNamedTokens(t))
	cert := m.tlsWith(t, m.clientCA.ClientBundle(t, trainerID))
	got := callAuth(t, m.addr, cert, map[string]string{"Authorization": "Bearer " + aliceToken})
	if got["grpc"] != codes.Unauthenticated.String() || got["mcp"] != "401" {
		t.Errorf("certificate and a named token: gRPC %s, MCP %s; want Unauthenticated and 401", got["grpc"], got["mcp"])
	}
	got = callAuth(t, m.addr, cert, map[string]string{portproxy.EnvAuthorizationHeader: "Bearer " + aliceToken})
	for _, r := range authRoutes[2:5] {
		if got[r] != "401" {
			t.Errorf("%s with a certificate and a named token in X-Env-Authorization = %s, want 401", r, got[r])
		}
	}
	if seen := m.daemonSaw(); len(seen) != 0 {
		t.Errorf("the daemon got %q, want no request", seen)
	}
	// Each credential alone passes.
	checkRoutes(t, "certificate alone", callAuth(t, m.addr, cert, nil), wantAll(codes.OK, http.StatusOK))
	checkRoutes(t, "named token alone", callAuth(t, m.addr, m.tlsWith(t), map[string]string{"Authorization": "Bearer " + aliceToken}), wantAll(codes.OK, http.StatusOK))
}

// TestCA47NamedTokensAndNoAuthConflict checks CA-47 through main:
// -insecure-no-auth with -auth-tokens-file ends main before it listens, and
// -auth-tokens-file alone starts without -authz-policy-file and without the
// warning about unauthenticated callers.
func TestCA47NamedTokensAndNoAuthConflict(t *testing.T) {
	if runAsMain() {
		return
	}
	tokens := writeNamedTokens(t)
	const want = "-insecure-no-auth cannot be set with -auth-tokens-file"
	if out := exitMain(t, "-listen=0.0.0.0:0", "-insecure-no-auth", "-auth-tokens-file="+tokens); !strings.Contains(out, want) {
		t.Errorf("output lacks %q:\n%s", want, out)
	}
	p := startMain(t, "-listen=0.0.0.0:0", "-ateapi="+startControl(t), "-insecure-plaintext", "-auth-tokens-file="+tokens)
	if logs := p.logs(); strings.Contains(logs, "callers are unauthenticated") {
		t.Errorf("main with -auth-tokens-file warned:\n%s", logs)
	}
}

// TestCA48NamedTokensPerAtespace checks CA-48 through main: with a policy
// that binds token:alice to ate-env and token:bob to team-b, each caller's
// gRPC, MCP and port-proxy requests pass in its own atespace and get
// PermissionDenied or 403 naming the principal in the other. A policy with
// the member token:* ends main before it listens.
func TestCA48NamedTokensPerAtespace(t *testing.T) {
	if runAsMain() {
		return
	}
	badPolicy := testcerts.WriteFile(t, t.TempDir(), "policy.yaml", []byte("bindings: [{members: ['token:*'], atespaces: [ate-env]}]\n"))
	if out := exitMain(t, "-listen=127.0.0.1:0", "-auth-tokens-file="+writeNamedTokens(t), "-authz-policy-file="+badPolicy); !strings.Contains(out, "token:*") {
		t.Errorf("a token:* member: output lacks it:\n%s", out)
	}
	m := startAuthMainWithPolicy(t, namedTokensPolicy, "-auth-tokens-file="+writeNamedTokens(t), "-port-proxy-atespaces=*")
	conn, err := grpc.NewClient(m.addr, grpc.WithTransportCredentials(credentials.NewTLS(m.tlsWith(t))))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := ateenvv1alpha.NewEnvironmentServiceClient(conn)
	for _, tc := range []struct {
		name, token, atespace string
		allowed               bool
	}{
		{"alice", aliceToken, "ate-env", true},
		{"alice", aliceToken, "team-b", false},
		{"bob", bobToken, "team-b", true},
		{"bob", bobToken, "ate-env", false},
	} {
		principal := "token:" + tc.name
		ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+tc.token)
		_, err := client.GetEnvironment(ctx, &ateenvv1alpha.GetEnvironmentRequest{Id: "env1", Atespace: tc.atespace})
		if denied := status.Code(err) == codes.PermissionDenied; denied == tc.allowed {
			t.Errorf("gRPC as %s in %s: %v, want allowed=%v", principal, tc.atespace, err, tc.allowed)
		}
		if status.Code(err) == codes.Unauthenticated {
			t.Errorf("gRPC as %s in %s: %v", principal, tc.atespace, err)
		}

		wantDenial := fmt.Sprintf("principal %q may not use atespace %q", principal, tc.atespace)
		code, _, body := m.httpDo(t, m.tlsWith(t), http.MethodPost, "/v1alpha/envs/env1/mcp?atespace="+tc.atespace, "", mcpInitialize,
			mcpHeaders(map[string]string{"Authorization": "Bearer " + tc.token}))
		switch {
		case tc.allowed && code != http.StatusOK:
			t.Errorf("MCP as %s in %s = %d %q, want 200", principal, tc.atespace, code, body)
		case !tc.allowed && (code != http.StatusForbidden || strings.TrimSpace(body) != wantDenial):
			t.Errorf("MCP as %s in %s = %d %q, want 403 %q", principal, tc.atespace, code, body, wantDenial)
		}

		path := "/v1alpha/atespaces/" + tc.atespace + "/envs/env1/ports/8000/hello"
		for hdrName, hdr := range map[string]map[string]string{
			"X-Env-Authorization": {portproxy.EnvAuthorizationHeader: "Bearer " + tc.token},
			"Authorization":       {"Authorization": "Bearer " + tc.token},
		} {
			code, _, body := m.httpDo(t, m.tlsWith(t), http.MethodGet, path, "", "", hdr)
			switch {
			case tc.allowed && (code == http.StatusUnauthorized || code == http.StatusForbidden):
				t.Errorf("port proxy (%s) as %s in %s = %d %q, want it past the policy", hdrName, principal, tc.atespace, code, body)
			case tc.allowed && tc.atespace == "ate-env" && (code != http.StatusOK || body != "daemon"):
				t.Errorf("port proxy (%s) as %s in %s = %d %q, want 200 daemon", hdrName, principal, tc.atespace, code, body)
			case !tc.allowed && (code != http.StatusForbidden || strings.TrimSpace(body) != wantDenial):
				t.Errorf("port proxy (%s) as %s in %s = %d %q, want 403 %q", hdrName, principal, tc.atespace, code, body, wantDenial)
			}
		}
	}
}

// TestCA49PortProxyForwardedNamedTokenRefused checks CA-49 through main: a
// port-proxy request whose Authorization, which the proxy would forward,
// holds a named token, Bearer or bare or as one element, gets 401 and does
// not reach the daemon, next to X-Env-Authorization or a client
// certificate, in each form. Another Authorization reaches the daemon
// unchanged.
func TestCA49PortProxyForwardedNamedTokenRefused(t *testing.T) {
	if runAsMain() {
		return
	}
	policy := `bindings:
  - members: ["mtls:` + trainerID + `", token:alice, token:bob]
    atespaces: [ate-env]
`
	m := startMTLSMainWithPolicy(t, false, policy, "-auth-tokens-file="+writeNamedTokens(t))
	cert := m.tlsWith(t, m.clientCA.ClientBundle(t, trainerID))
	for _, v := range []string{"Bearer " + aliceToken, "bearer  " + aliceToken, aliceToken, "Basic eDp5, Bearer " + bobToken, "Bearer " + bobToken} {
		for name, tc := range map[string]struct {
			cfg    *tls.Config
			header map[string]string
		}{
			"X-Env-Authorization": {m.tlsWith(t), map[string]string{portproxy.EnvAuthorizationHeader: "Bearer " + aliceToken, "Authorization": v}},
			"client certificate":  {cert, map[string]string{"Authorization": v}},
		} {
			got := callAuth(t, m.addr, tc.cfg, tc.header)
			for _, r := range authRoutes[2:5] {
				if got[r] != "401" {
					t.Errorf("%s, Authorization %q: %s = %s, want 401", name, v, r, got[r])
				}
			}
		}
	}
	if seen := m.daemonSaw(); len(seen) != 0 {
		t.Fatalf("the daemon got %q, want no request", seen)
	}
	got := callAuth(t, m.addr, m.tlsWith(t), map[string]string{portproxy.EnvAuthorizationHeader: "Bearer " + aliceToken, "Authorization": "Bearer daemon-token"})
	for _, r := range authRoutes[2:5] {
		if got[r] != "200" {
			t.Errorf("%s with the daemon's Authorization = %s, want 200", r, got[r])
		}
	}
	for _, v := range m.daemonSaw() {
		if v != "Bearer daemon-token" {
			t.Errorf("the daemon got Authorization %q, want %q", v, "Bearer daemon-token")
		}
	}
}
