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
	"bufio"
	"context"
	"crypto/tls"
	"encoding/base64"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/internaltest/fakeoidc"
	"github.com/agent-substrate/env/internal/internaltest/fakerouter"
	"github.com/agent-substrate/env/internal/internaltest/testcerts"
	"github.com/agent-substrate/env/internal/portproxy"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
)

// trainerPolicy binds the test certificate's principal and the static token
// to ate-env, the atespace of env1.
const trainerPolicy = `bindings:
  - members: ["mtls:` + trainerID + `", token:static]
    atespaces: [ate-env]
`

const (
	mcpInitialize = `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}`
	mcpReadFile   = `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"read_file","arguments":{"path":"/whoami"}}}`
)

func mcpHeaders(extra map[string]string) map[string]string {
	h := map[string]string{
		"Content-Type": "application/json",
		"Accept":       "application/json, text/event-stream",
	}
	for k, v := range extra {
		h[k] = v
	}
	return h
}

func basicCapability(capability string) string {
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(portproxy.CapabilityUser+":"+capability))
}

// stubGuestFS serves FileSystemService.ReadFile for MCP tests without
// importing guest/.
type stubGuestFS struct {
	ateenvv1alpha.UnimplementedFileSystemServiceServer
	ateenvv1alpha.UnimplementedProcessServiceServer
	content string
	calls   atomic.Int32
}

func (s *stubGuestFS) ReadFile(_ *ateenvv1alpha.ReadFileRequest, stream grpc.ServerStreamingServer[ateenvv1alpha.ReadFileResponse]) error {
	s.calls.Add(1)
	return stream.Send(&ateenvv1alpha.ReadFileResponse{Chunk: []byte(s.content)})
}

// registerStubGuest registers a guest gRPC server on router for envID that
// serves content from ReadFile, counts requests, and records the last
// ate-target-actor header received.
func registerStubGuest(t *testing.T, router *fakerouter.Router, envID, content string) (*stubGuestFS, *atomic.Value) {
	t.Helper()
	stub := &stubGuestFS{content: content}
	gs := grpc.NewServer()
	ateenvv1alpha.RegisterFileSystemServiceServer(gs, stub)
	ateenvv1alpha.RegisterProcessServiceServer(gs, stub)
	t.Cleanup(gs.Stop)
	var lastTarget atomic.Value
	router.Register(envID, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastTarget.Store(r.Header.Get(ate.TargetActorHeader))
		gs.ServeHTTP(w, r)
	}))
	return stub, &lastTarget
}

// registerWSEchoDaemon installs a WebSocket echo daemon on envID:port that
// completes the 101 upgrade and echoes each newline-terminated line as
// "re:<line>" until the client closes the connection.
func registerWSEchoDaemon(router *fakerouter.Router, envID string, port int) *atomic.Int32 {
	var hits atomic.Int32
	router.RegisterPort(envID, port, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			io.WriteString(w, "daemon")
			return
		}
		conn, rw, err := http.NewResponseController(w).Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n")
		if err := rw.Flush(); err != nil {
			return
		}
		for {
			line, err := rw.ReadString('\n')
			if err != nil {
				return
			}
			if _, err := rw.WriteString("re:" + line); err != nil {
				return
			}
			if err := rw.Flush(); err != nil {
				return
			}
		}
	}))
	return &hits
}

// httpDo sends an HTTP request to m with tlsCfg and header, does not follow
// redirects, and returns its status code, headers and body.
func (m *mtlsMain) httpDo(t *testing.T, tlsCfg *tls.Config, method, path, host, body string, header map[string]string) (int, http.Header, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, "https://"+m.addr+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if host != "" {
		req.Host = host
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	client := &http.Client{
		Transport:     &http.Transport{TLSClientConfig: tlsCfg, DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	return resp.StatusCode, resp.Header, string(b)
}

// dialWSUpgrade opens a TLS HTTP/1.1 connection to m and sends a WebSocket
// upgrade request. When status is 101, conn and br stay open for the caller
// to exchange bytes and close; otherwise conn is closed before returning.
func (m *mtlsMain) dialWSUpgrade(t *testing.T, tlsCfg *tls.Config, path, host string, header map[string]string) (int, string, net.Conn, *bufio.Reader) {
	t.Helper()
	cfg := tlsCfg.Clone()
	cfg.NextProtos = []string{"http/1.1"}
	conn, err := tls.Dial("tcp", m.addr, cfg)
	if err != nil {
		t.Fatalf("tls.Dial: %v", err)
	}
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	if host == "" {
		host = m.addr
	}
	var b strings.Builder
	fmt.Fprintf(&b, "GET %s HTTP/1.1\r\nHost: %s\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n", path, host)
	for k, v := range header {
		fmt.Fprintf(&b, "%s: %s\r\n", k, v)
	}
	b.WriteString("\r\n")
	if _, err := io.WriteString(conn, b.String()); err != nil {
		conn.Close()
		t.Fatalf("write upgrade request: %v", err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		conn.Close()
		t.Fatalf("read upgrade response: %v", err)
	}
	if resp.StatusCode == http.StatusSwitchingProtocols {
		return resp.StatusCode, "", conn, br
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	conn.Close()
	return resp.StatusCode, string(body), nil, nil
}

// TestCA7InvalidPolicyFileEndsMain checks CA-7 through main: a policy file
// that is missing or not valid ends the process before it serves.
func TestCA7InvalidPolicyFileEndsMain(t *testing.T) {
	if runAsMain() {
		return
	}
	dir := t.TempDir()
	for name, path := range map[string]string{
		"invalid": testcerts.WriteFile(t, dir, "policy.yaml", []byte("bindings: [{members: ['oidc:*'], atespaces: [a]}]\n")),
		"missing": dir + "/missing.yaml",
	} {
		out := exitMain(t, "-listen=127.0.0.1:0", "-authz-policy-file="+path)
		if !strings.Contains(out, "-authz-policy-file") {
			t.Errorf("%s: output lacks -authz-policy-file:\n%s", name, out)
		}
	}
}

// TestCA11NoPolicyAllowsAll checks CA-11: without -authz-policy-file the
// gRPC chain has no policy check, thus each principal reaches each
// atespace and an atespace that is not a DNS label gets no InvalidArgument
// from it, the port proxy has no Authorize, and MCP runs no DNS-label check.
func TestCA11NoPolicyAllowsAll(t *testing.T) {
	if runAsMain() {
		return
	}
	{
		srv := grpc.NewServer(grpcServerOptions(apiservice.NewAuthenticator(nil, nil, false, nil, nil), nil, nil, false)...)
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
		for _, space := range []string{"", "team-z", "Not_A_Label"} {
			if _, err := ateenvv1alpha.NewEnvironmentServiceClient(conn).GetEnvironment(context.Background(), &ateenvv1alpha.GetEnvironmentRequest{Id: "e1", Atespace: space}); err != nil {
				t.Errorf("atespace %q: %v", space, err)
			}
		}
	}
	tok, err := apiservice.NewBearerAuth("tok")
	if err != nil {
		t.Fatal(err)
	}
	if opts := portProxyOptions(portproxy.Options{}, apiservice.New(nil, "127.0.0.1:1", ""), apiservice.NewAuthenticator(tok, nil, false, nil, nil), nil); opts.Authorize != nil {
		t.Error("without a policy the port proxy has an Authorize")
	}
	// Without -authz-policy-file, MCP does not run CA-9's DNS-label check.
	m := startAuthMainWithPolicy(t, "")
	if code, _, body := m.httpDo(t, m.tlsWith(t), http.MethodPost, "/v1alpha/envs/Not_A_Label/mcp?atespace=Also_Bad", "", mcpInitialize, mcpHeaders(nil)); code != http.StatusOK {
		t.Errorf("MCP with non-DNS labels and no policy = %d %q, want 200", code, body)
	}
}

// TestCA36HealthzWithoutCredential checks CA-36: GET /healthz answers 200
// with the body ok to a request with no credential, with the static token
// and with client certificates on, and with -authz-policy-file whose
// bindings name no anonymous principal.
func TestCA36HealthzWithoutCredential(t *testing.T) {
	if runAsMain() {
		return
	}
	m := startMTLSMainWithPolicy(t, true, trainerPolicy)
	client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{TLSClientConfig: m.tlsWith(t), DisableKeepAlives: true}}
	resp, err := client.Get("https://" + m.addr + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != "ok" {
		t.Errorf("GET /healthz = %d %q, want 200 ok", resp.StatusCode, body)
	}
	// The other routes do need a credential.
	conn, err := grpc.NewClient(m.addr, grpc.WithTransportCredentials(credentials.NewTLS(m.tlsWith(t))))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := ateenvv1alpha.NewEnvironmentServiceClient(conn).GetServerInfo(context.Background(), &ateenvv1alpha.GetServerInfoRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Errorf("GetServerInfo without a credential: %v, want Unauthenticated", err)
	}
}

// TestCA28GRPCAuthzThroughMain checks CA-28 and CA-30 through main with
// -authz-policy-file: a bound certificate passes GetServerInfo, an unbound
// certificate gets PermissionDenied on unary and streaming (ReadFile) calls
// before dialing the router, and authz runs before unknown-field rejection.
func TestCA28GRPCAuthzThroughMain(t *testing.T) {
	if runAsMain() {
		return
	}
	m := startMTLSMainWithPolicy(t, true, trainerPolicy)
	for id, want := range map[string]codes.Code{
		trainerID:                           codes.OK,
		"spiffe://cluster.local/ns/rl/sa/x": codes.PermissionDenied,
	} {
		conn, err := grpc.NewClient(m.addr, grpc.WithTransportCredentials(credentials.NewTLS(m.tlsWith(t, m.clientCA.ClientBundle(t, id)))))
		if err != nil {
			t.Fatal(err)
		}
		_, err = ateenvv1alpha.NewEnvironmentServiceClient(conn).GetServerInfo(context.Background(), &ateenvv1alpha.GetServerInfoRequest{})
		conn.Close()
		if status.Code(err) != want {
			t.Errorf("GetServerInfo as mtls:%s: %v, want %v", id, err, want)
		}
	}

	unboundTLS := m.tlsWith(t, m.clientCA.ClientBundle(t, "spiffe://cluster.local/ns/rl/sa/x"))
	uconn, err := grpc.NewClient(m.addr, grpc.WithTransportCredentials(credentials.NewTLS(unboundTLS)))
	if err != nil {
		t.Fatal(err)
	}
	defer uconn.Close()
	rctx := metadata.AppendToOutgoingContext(context.Background(), "x-env-id", "env1")
	stream, err := ateenvv1alpha.NewFileSystemServiceClient(uconn).ReadFile(rctx, &ateenvv1alpha.ReadFileRequest{Path: "/etc/hosts"})
	if err == nil {
		_, err = stream.Recv()
	}
	if status.Code(err) != codes.PermissionDenied {
		t.Errorf("ReadFile as unbound cert: %v, want PermissionDenied", err)
	}
	unknownReq := &ateenvv1alpha.GetServerInfoRequest{}
	unknownReq.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 1))
	if _, err := ateenvv1alpha.NewEnvironmentServiceClient(uconn).GetServerInfo(context.Background(), unknownReq); status.Code(err) != codes.PermissionDenied {
		t.Errorf("GetServerInfo with unknown field as unbound cert: %v, want PermissionDenied before unknownfields", err)
	}
	if n := m.router.AcceptedConns(); n != 0 {
		t.Errorf("the router accepted %d connection(s), want 0", n)
	}
}

// TestCA9MCPDenied checks CA-9 through main: with -authz-policy-file, an
// MCP request whose principal is not bound to its atespace query parameter
// (default ate-env) gets 403 naming the principal and the atespace, with no
// guest connection dialed, across mTLS, OIDC, static-token and anonymous
// principals.
func TestCA9MCPDenied(t *testing.T) {
	if runAsMain() {
		return
	}
	iss := fakeoidc.New(t)
	policy := `bindings:
  - members:
      - "mtls:` + trainerID + `"
      - "oidc:cluster:` + oidcSubject + `"
    atespaces: [team-a]
  - members: [token:static]
    atespaces: [team-b]
`
	m := startMTLSMainWithPolicy(t, true, policy, "-oidc-config-file="+oidcConfigFile(t, iss))
	stub, _ := registerStubGuest(t, m.router, "env1", "secret")
	const unboundCertID = "spiffe://cluster.local/ns/rl/sa/other"
	boundCertTLS := m.tlsWith(t, m.clientCA.ClientBundle(t, trainerID))
	unboundCertTLS := m.tlsWith(t, m.clientCA.ClientBundle(t, unboundCertID))
	boundOIDC := iss.Sign(t, fakeoidc.RSAKey, idClaims(iss, nil))
	unboundOIDC := iss.Sign(t, fakeoidc.RSAKey, idClaims(iss, map[string]any{"sub": "other"}))

	for _, tc := range []struct {
		name      string
		method    string
		tlsCfg    *tls.Config
		auth      string
		path      string
		principal string
		atespace  string
	}{
		{"mTLS default atespace", http.MethodPost, boundCertTLS, "", "/v1alpha/envs/env1/mcp", "mtls:" + trainerID, "ate-env"},
		{"mTLS empty atespace", http.MethodPost, boundCertTLS, "", "/v1alpha/envs/env1/mcp?atespace=", "mtls:" + trainerID, "ate-env"},
		{"mTLS other atespace", http.MethodPost, boundCertTLS, "", "/v1alpha/envs/env1/mcp?atespace=team-b", "mtls:" + trainerID, "team-b"},
		{"mTLS GET other atespace", http.MethodGet, boundCertTLS, "", "/v1alpha/envs/env1/mcp?atespace=team-b", "mtls:" + trainerID, "team-b"},
		{"mTLS DELETE other atespace", http.MethodDelete, boundCertTLS, "", "/v1alpha/envs/env1/mcp?atespace=team-b", "mtls:" + trainerID, "team-b"},
		{"mTLS unbound cert", http.MethodPost, unboundCertTLS, "", "/v1alpha/envs/env1/mcp?atespace=team-a", "mtls:" + unboundCertID, "team-a"},
		{"OIDC default atespace", http.MethodPost, m.tlsWith(t), "Bearer " + boundOIDC, "/v1alpha/envs/env1/mcp", "oidc:cluster:" + oidcSubject, "ate-env"},
		{"OIDC other atespace", http.MethodPost, m.tlsWith(t), "Bearer " + boundOIDC, "/v1alpha/envs/env1/mcp?atespace=team-b", "oidc:cluster:" + oidcSubject, "team-b"},
		{"OIDC unbound sub", http.MethodPost, m.tlsWith(t), "Bearer " + unboundOIDC, "/v1alpha/envs/env1/mcp?atespace=team-a", "oidc:cluster:other", "team-a"},
		{"static token default atespace", http.MethodPost, m.tlsWith(t), "Bearer " + staticToken, "/v1alpha/envs/env1/mcp", apiservice.PrincipalStaticToken, "ate-env"},
		{"static token other atespace", http.MethodPost, m.tlsWith(t), "Bearer " + staticToken, "/v1alpha/envs/env1/mcp?atespace=team-a", apiservice.PrincipalStaticToken, "team-a"},
	} {
		extra := map[string]string{}
		if tc.auth != "" {
			extra["Authorization"] = tc.auth
		}
		reqBody := ""
		if tc.method == http.MethodPost {
			reqBody = mcpReadFile
		}
		code, _, body := m.httpDo(t, tc.tlsCfg, tc.method, tc.path, "", reqBody, mcpHeaders(extra))
		want := fmt.Sprintf("principal %q may not use atespace %q", tc.principal, tc.atespace)
		if code != http.StatusForbidden || strings.TrimSpace(body) != want {
			t.Errorf("%s: got %d %q, want 403 %q", tc.name, code, strings.TrimSpace(body), want)
		}
	}
	// Unauthenticated request gets 401 before the policy check.
	if code, _, _ := m.httpDo(t, m.tlsWith(t), http.MethodPost, "/v1alpha/envs/env1/mcp?atespace=team-a", "", mcpReadFile, mcpHeaders(nil)); code != http.StatusUnauthorized {
		t.Errorf("unauthenticated MCP = %d, want 401", code)
	}
	if n := m.router.AcceptedConns(); n != 0 || stub.calls.Load() != 0 {
		t.Errorf("denied MCP calls dialed router=%d guest=%d, want 0 and 0", n, stub.calls.Load())
	}
	// Positive control: an allowed mcpReadFile dials the router and reaches the guest.
	if code, _, body := m.httpDo(t, boundCertTLS, http.MethodPost, "/v1alpha/envs/env1/mcp?atespace=team-a", "", mcpReadFile, mcpHeaders(nil)); code != http.StatusOK || !strings.Contains(body, "secret") {
		t.Fatalf("positive control allowed MCP: got %d %q, want 200 secret", code, body)
	}
	if m.router.AcceptedConns() == 0 || stub.calls.Load() != 1 {
		t.Fatalf("positive control did not dial router (%d) or guest (%d)", m.router.AcceptedConns(), stub.calls.Load())
	}

	// Anonymous principal with -authz-policy-file and no authenticator.
	anon := startAuthMainWithPolicy(t, "bindings: [{members: [anonymous], atespaces: [team-a]}]\n")
	anonStub, _ := registerStubGuest(t, anon.router, "env1", "anon-secret")
	for _, tc := range []struct{ path, space string }{
		{"/v1alpha/envs/env1/mcp", "ate-env"},
		{"/v1alpha/envs/env1/mcp?atespace=team-b", "team-b"},
	} {
		code, _, body := anon.httpDo(t, anon.tlsWith(t), http.MethodPost, tc.path, "", mcpReadFile, mcpHeaders(nil))
		want := fmt.Sprintf("principal %q may not use atespace %q", apiservice.PrincipalAnonymous, tc.space)
		if code != http.StatusForbidden || strings.TrimSpace(body) != want {
			t.Errorf("anonymous %s: got %d %q, want 403 %q", tc.path, code, strings.TrimSpace(body), want)
		}
	}
	if n := anon.router.AcceptedConns(); n != 0 || anonStub.calls.Load() != 0 {
		t.Errorf("anonymous denied MCP dialed router=%d guest=%d, want 0 and 0", n, anonStub.calls.Load())
	}
}

// TestCA9MCPAllowed checks CA-9 through main: with -authz-policy-file,
// principals bound to an atespace (exact, prefix, static token and
// anonymous) reach the guest over MCP and run tools.
func TestCA9MCPAllowed(t *testing.T) {
	if runAsMain() {
		return
	}
	iss := fakeoidc.New(t)
	const exactID = "spiffe://cluster.local/ns/exact/sa/eval"
	policy := `bindings:
  - members:
      - "mtls:` + exactID + `"
      - "mtls:spiffe://cluster.local/ns/rl/*"
      - "oidc:cluster:system:serviceaccount:rl:*"
      - token:static
    atespaces: [ate-env, team-a]
`
	m := startMTLSMainWithPolicy(t, true, policy, "-oidc-config-file="+oidcConfigFile(t, iss))
	stub, lastTarget := registerStubGuest(t, m.router, "env1", "mcp-allowed-ok")
	oidcTok := iss.Sign(t, fakeoidc.RSAKey, idClaims(iss, nil))

	for _, tc := range []struct {
		name       string
		tlsCfg     *tls.Config
		auth       string
		path       string
		wantTarget string
	}{
		{"mTLS exact member", m.tlsWith(t, m.clientCA.ClientBundle(t, exactID)), "", "/v1alpha/envs/env1/mcp", "ate-env/env1"},
		{"mTLS prefix default atespace", m.tlsWith(t, m.clientCA.ClientBundle(t, trainerID)), "", "/v1alpha/envs/env1/mcp", "ate-env/env1"},
		{"mTLS prefix explicit atespace", m.tlsWith(t, m.clientCA.ClientBundle(t, trainerID)), "", "/v1alpha/envs/env1/mcp?atespace=team-a", "team-a/env1"},
		{"OIDC prefix member", m.tlsWith(t), "Bearer " + oidcTok, "/v1alpha/envs/env1/mcp?atespace=team-a", "team-a/env1"},
		{"static token", m.tlsWith(t), "Bearer " + staticToken, "/v1alpha/envs/env1/mcp", "ate-env/env1"},
	} {
		extra := map[string]string{}
		if tc.auth != "" {
			extra["Authorization"] = tc.auth
		}
		code, _, body := m.httpDo(t, tc.tlsCfg, http.MethodPost, tc.path, "", mcpReadFile, mcpHeaders(extra))
		if code != http.StatusOK || !strings.Contains(body, "mcp-allowed-ok") {
			t.Errorf("%s: got %d %q, want 200 with mcp-allowed-ok", tc.name, code, body)
		}
		if got, _ := lastTarget.Load().(string); got != tc.wantTarget {
			t.Errorf("%s: target actor = %q, want %q", tc.name, got, tc.wantTarget)
		}
	}
	if got := stub.calls.Load(); got != 5 {
		t.Errorf("guest ReadFile calls = %d, want 5", got)
	}

	// Anonymous allowed on its bound atespace.
	anon := startAuthMainWithPolicy(t, "bindings: [{members: [anonymous], atespaces: [team-a]}]\n")
	anonStub, _ := registerStubGuest(t, anon.router, "env1", "anon-ok")
	code, _, body := anon.httpDo(t, anon.tlsWith(t), http.MethodPost, "/v1alpha/envs/env1/mcp?atespace=team-a", "", mcpReadFile, mcpHeaders(nil))
	if code != http.StatusOK || !strings.Contains(body, "anon-ok") || anonStub.calls.Load() != 1 {
		t.Errorf("anonymous allowed MCP: got %d %q (calls=%d), want 200 anon-ok", code, body, anonStub.calls.Load())
	}
}

// TestCA9MCPSessionIDDoesNotCrossAtespaces checks CA-9 through main:
// repeating the Mcp-Session-Id of another principal's allowed MCP request
// reaches no environment outside the request's own URL atespace.
func TestCA9MCPSessionIDDoesNotCrossAtespaces(t *testing.T) {
	if runAsMain() {
		return
	}
	const (
		teamACert = "spiffe://cluster.local/ns/team-a/sa/trainer"
		teamBCert = "spiffe://cluster.local/ns/team-b/sa/trainer"
	)
	policy := `bindings:
  - members: ["mtls:` + teamACert + `"]
    atespaces: [team-a]
  - members: ["mtls:` + teamBCert + `"]
    atespaces: [team-b]
`
	m := startMTLSMainWithPolicy(t, false, policy)
	stubA, _ := registerStubGuest(t, m.router, "env-a", "secret-in-team-a")
	stubB, targetB := registerStubGuest(t, m.router, "env-b", "data-in-team-b")
	tlsA := m.tlsWith(t, m.clientCA.ClientBundle(t, teamACert))
	tlsB := m.tlsWith(t, m.clientCA.ClientBundle(t, teamBCert))

	// Principal A initializes and invokes a tool in team-a.
	code, hdr, body := m.httpDo(t, tlsA, http.MethodPost, "/v1alpha/envs/env-a/mcp?atespace=team-a", "", mcpInitialize, mcpHeaders(nil))
	if code != http.StatusOK {
		t.Fatalf("team-a initialize: got %d %q, want 200", code, body)
	}
	sid := hdr.Get("Mcp-Session-Id")
	if sid != "" {
		t.Errorf("stateless MCP returned Mcp-Session-Id %q, want empty", sid)
	}
	code, _, body = m.httpDo(t, tlsA, http.MethodPost, "/v1alpha/envs/env-a/mcp?atespace=team-a", "", mcpReadFile, mcpHeaders(nil))
	if code != http.StatusOK || !strings.Contains(body, "secret-in-team-a") {
		t.Fatalf("team-a read_file: got %d %q, want 200 secret-in-team-a", code, body)
	}
	callsABefore := stubA.calls.Load()

	// Repeat A's session id (or a synthetic one when stateless returns none)
	// from Principal B against team-b's URL and against team-a's URL.
	replaySID := sid
	if replaySID == "" {
		replaySID = "session-from-team-a"
	}
	code, _, body = m.httpDo(t, tlsB, http.MethodPost, "/v1alpha/envs/env-b/mcp?atespace=team-b", "", mcpReadFile,
		mcpHeaders(map[string]string{"Mcp-Session-Id": replaySID}))
	if code != http.StatusOK || !strings.Contains(body, "data-in-team-b") || strings.Contains(body, "secret-in-team-a") {
		t.Errorf("team-b with Mcp-Session-Id: got %d %q, want 200 data-in-team-b only", code, body)
	}
	if stubB.calls.Load() != 1 || targetB.Load() != "team-b/env-b" {
		t.Errorf("team-b guest calls=%d target=%v; want 1 and team-b/env-b", stubB.calls.Load(), targetB.Load())
	}
	if stubA.calls.Load() != callsABefore {
		t.Errorf("team-a guest saw %d extra call(s) when team-b replayed Mcp-Session-Id, want 0", stubA.calls.Load()-callsABefore)
	}

	code, _, body = m.httpDo(t, tlsB, http.MethodPost, "/v1alpha/envs/env-a/mcp?atespace=team-a", "", mcpReadFile,
		mcpHeaders(map[string]string{"Mcp-Session-Id": replaySID}))
	want := fmt.Sprintf("principal %q may not use atespace %q", "mtls:"+teamBCert, "team-a")
	if code != http.StatusForbidden || strings.TrimSpace(body) != want {
		t.Errorf("team-b calling team-a with Mcp-Session-Id: got %d %q, want 403 %q", code, strings.TrimSpace(body), want)
	}
	if stubA.calls.Load() != callsABefore {
		t.Errorf("team-a guest saw %d extra call(s) after denied MCP call, want 0", stubA.calls.Load()-callsABefore)
	}
}

// TestCA9MCPRejectsNonDNSLabel checks CA-9 through main: with a policy, an
// MCP request whose atespace query parameter or path id is not a DNS label
// (also after %2F unescaping) gets 400 before the policy lookup, for both a
// bound and an unbound principal, with no guest connection dialed.
func TestCA9MCPRejectsNonDNSLabel(t *testing.T) {
	if runAsMain() {
		return
	}
	policy := `bindings:
  - members: ["mtls:` + trainerID + `"]
    atespaces: ['*']
`
	m := startMTLSMainWithPolicy(t, false, policy)
	stub, _ := registerStubGuest(t, m.router, "env1", "ok")
	boundTLS := m.tlsWith(t, m.clientCA.ClientBundle(t, trainerID))
	unboundTLS := m.tlsWith(t, m.clientCA.ClientBundle(t, "spiffe://cluster.local/ns/rl/sa/unbound"))

	badPaths := map[string]struct {
		path, wantSubstr string
	}{
		"id with %2F":              {"/v1alpha/envs/a%2Fb/mcp", "is not a DNS label"},
		"id with lowercase %2f":    {"/v1alpha/envs/a%2fb/mcp", "is not a DNS label"},
		"id with double %252F":     {"/v1alpha/envs/a%252Fb/mcp", "is not a DNS label"},
		"id with uppercase":        {"/v1alpha/envs/BadID/mcp", "is not a DNS label"},
		"id with underscore":       {"/v1alpha/envs/bad_id/mcp", "is not a DNS label"},
		"id with leading dash":     {"/v1alpha/envs/-bad/mcp", "is not a DNS label"},
		"id with dot":              {"/v1alpha/envs/a.b/mcp", "is not a DNS label"},
		"id over 63 chars":         {"/v1alpha/envs/" + strings.Repeat("a", 64) + "/mcp", "is not a DNS label"},
		"atespace with %2F":        {"/v1alpha/envs/env1/mcp?atespace=a%2Fb", "is not a DNS label"},
		"atespace with uppercase":  {"/v1alpha/envs/env1/mcp?atespace=Team-A", "is not a DNS label"},
		"atespace with underscore": {"/v1alpha/envs/env1/mcp?atespace=team_a", "is not a DNS label"},
		"atespace leading dash":    {"/v1alpha/envs/env1/mcp?atespace=-team", "is not a DNS label"},
		"atespace star":            {"/v1alpha/envs/env1/mcp?atespace=*", "is not a DNS label"},
		"atespace over 63 chars":   {"/v1alpha/envs/env1/mcp?atespace=" + strings.Repeat("a", 64), "is not a DNS label"},
		"atespace bad escape":      {"/v1alpha/envs/env1/mcp?atespace=%ZZ", "invalid query"},
		"repeated atespace":        {"/v1alpha/envs/env1/mcp?atespace=team-a&atespace=team-b", "more than once"},
		"semicolon in query":       {"/v1alpha/envs/env1/mcp?foo=1;atespace=team-b", "invalid query"},
	}
	for who, cfg := range map[string]*tls.Config{"bound": boundTLS, "unbound": unboundTLS} {
		for name, tc := range badPaths {
			code, _, body := m.httpDo(t, cfg, http.MethodPost, tc.path, "", mcpReadFile, mcpHeaders(nil))
			if code != http.StatusBadRequest || !strings.Contains(body, tc.wantSubstr) {
				t.Errorf("%s, %s (%s): got %d %q, want 400 with %q", who, name, tc.path, code, strings.TrimSpace(body), tc.wantSubstr)
			}
		}
	}
	// Authentication runs before DNS-label validation.
	if code, _, _ := m.httpDo(t, m.tlsWith(t), http.MethodPost, "/v1alpha/envs/a%2Fb/mcp", "", mcpReadFile, mcpHeaders(nil)); code != http.StatusUnauthorized {
		t.Errorf("unauthenticated invalid-label MCP = %d, want 401", code)
	}
	if n := m.router.AcceptedConns(); n != 0 || stub.calls.Load() != 0 {
		t.Errorf("invalid MCP labels dialed router=%d guest=%d, want 0 and 0", n, stub.calls.Load())
	}
	// Positive control: valid labels with mcpReadFile dial the router and reach the guest.
	if code, _, body := m.httpDo(t, boundTLS, http.MethodPost, "/v1alpha/envs/env1/mcp", "", mcpReadFile, mcpHeaders(nil)); code != http.StatusOK || !strings.Contains(body, "ok") {
		t.Fatalf("positive control valid MCP: got %d %q, want 200 ok", code, body)
	}
	if m.router.AcceptedConns() == 0 || stub.calls.Load() != 1 {
		t.Fatalf("positive control did not dial router (%d) or guest (%d)", m.router.AcceptedConns(), stub.calls.Load())
	}
}

// TestCA10PortProxyDeniedAllForms checks CA-10 through main: with
// -authz-policy-file, a port-proxy request in the header, path or hostname
// form whose principal is not bound to the target's atespace gets 403
// naming the principal and the atespace before any wake or router dial,
// across mTLS, OIDC, static-token and anonymous principals, while bound
// requests reach the daemon.
func TestCA10PortProxyDeniedAllForms(t *testing.T) {
	if runAsMain() {
		return
	}
	iss := fakeoidc.New(t)
	policy := `bindings:
  - members:
      - "mtls:` + trainerID + `"
      - "oidc:cluster:` + oidcSubject + `"
      - token:static
    atespaces: [ate-env]
`
	m := startMTLSMainWithPolicy(t, true, policy,
		"-oidc-config-file="+oidcConfigFile(t, iss),
		"-port-proxy-atespaces=*",
	)
	const unboundCertID = "spiffe://cluster.local/ns/rl/sa/other"
	boundCertTLS := m.tlsWith(t, m.clientCA.ClientBundle(t, trainerID))
	unboundCertTLS := m.tlsWith(t, m.clientCA.ClientBundle(t, unboundCertID))
	boundOIDC := iss.Sign(t, fakeoidc.RSAKey, idClaims(iss, nil))
	unboundOIDC := iss.Sign(t, fakeoidc.RSAKey, idClaims(iss, map[string]any{"sub": "other"}))

	type formSpec struct {
		name, path, host string
		header           map[string]string
	}
	formsFor := func(atespace string) []formSpec {
		if atespace == "" {
			return []formSpec{
				{"header form", "/hello", "", map[string]string{portproxy.EnvIDHeader: "env1", portproxy.EnvPortHeader: "8000", portproxy.EnvWakeWaitHeader: "5"}},
				{"path form", "/v1alpha/envs/env1/ports/8000/hello", "", map[string]string{portproxy.EnvWakeWaitHeader: "5"}},
				{"hostname form", "/hello", "8000-env1.ports.test", map[string]string{portproxy.EnvWakeWaitHeader: "5"}},
			}
		}
		return []formSpec{
			{"header form", "/hello", "", map[string]string{portproxy.EnvIDHeader: "env1", portproxy.EnvAtespaceHeader: atespace, portproxy.EnvPortHeader: "8000", portproxy.EnvWakeWaitHeader: "5"}},
			{"path form", "/v1alpha/atespaces/" + atespace + "/envs/env1/ports/8000/hello", "", map[string]string{portproxy.EnvWakeWaitHeader: "5"}},
			{"hostname form", "/hello", "8000-env1." + atespace + ".ports.test", map[string]string{portproxy.EnvWakeWaitHeader: "5"}},
		}
	}

	deniedCases := []struct {
		name      string
		tlsCfg    *tls.Config
		authHdr   map[string]string
		atespace  string
		wantSpace string
		principal string
	}{
		{"mTLS other atespace", boundCertTLS, nil, "team-b", "team-b", "mtls:" + trainerID},
		{"mTLS unbound cert", unboundCertTLS, nil, "", "ate-env", "mtls:" + unboundCertID},
		{"OIDC other atespace", m.tlsWith(t), map[string]string{portproxy.EnvAuthorizationHeader: "Bearer " + boundOIDC}, "team-b", "team-b", "oidc:cluster:" + oidcSubject},
		{"OIDC unbound sub", m.tlsWith(t), map[string]string{"Authorization": "Bearer " + unboundOIDC}, "", "ate-env", "oidc:cluster:other"},
		{"static token Authorization other atespace", m.tlsWith(t), map[string]string{"Authorization": "Bearer " + staticToken}, "team-b", "team-b", apiservice.PrincipalStaticToken},
		{"static token X-Env-Authorization other atespace", m.tlsWith(t), map[string]string{portproxy.EnvAuthorizationHeader: "Bearer " + staticToken}, "team-b", "team-b", apiservice.PrincipalStaticToken},
	}
	for _, tc := range deniedCases {
		wantBody := fmt.Sprintf("principal %q may not use atespace %q", tc.principal, tc.wantSpace)
		for _, f := range formsFor(tc.atespace) {
			hdr := map[string]string{}
			for k, v := range f.header {
				hdr[k] = v
			}
			for k, v := range tc.authHdr {
				hdr[k] = v
			}
			code, _, body := m.httpDo(t, tc.tlsCfg, http.MethodGet, f.path, f.host, "", hdr)
			if code != http.StatusForbidden || strings.TrimSpace(body) != wantBody {
				t.Errorf("%s (%s): got %d %q, want 403 %q", tc.name, f.name, code, strings.TrimSpace(body), wantBody)
			}
			// WebSocket upgrade in each form gets the same 403.
			wsHdr := map[string]string{}
			for k, v := range hdr {
				wsHdr[k] = v
			}
			wsCode, wsBody, conn, _ := m.dialWSUpgrade(t, tc.tlsCfg, f.path, f.host, wsHdr)
			if conn != nil {
				conn.Close()
			}
			if wsCode != http.StatusForbidden || strings.TrimSpace(wsBody) != wantBody {
				t.Errorf("%s WebSocket (%s): got %d %q, want 403 %q", tc.name, f.name, wsCode, strings.TrimSpace(wsBody), wantBody)
			}
		}
	}
	// Unauthenticated request gets 401 before the policy check.
	for _, f := range formsFor("team-b") {
		if code, _, _ := m.httpDo(t, m.tlsWith(t), http.MethodGet, f.path, f.host, "", f.header); code != http.StatusUnauthorized {
			t.Errorf("unauthenticated (%s): got %d, want 401", f.name, code)
		}
	}
	if n := m.router.AcceptedConns(); n != 0 {
		t.Errorf("router accepted %d connection(s) for denied requests, want 0", n)
	}
	if seen := m.daemonSaw(); len(seen) != 0 {
		t.Errorf("daemon saw %d request(s) for denied calls, want 0", len(seen))
	}

	// Bound requests succeed in all three forms for mTLS, OIDC and static token.
	for _, tc := range []struct {
		name    string
		tlsCfg  *tls.Config
		authHdr map[string]string
	}{
		{"mTLS bound", boundCertTLS, nil},
		{"OIDC bound", m.tlsWith(t), map[string]string{portproxy.EnvAuthorizationHeader: "Bearer " + boundOIDC}},
		{"static token bound", m.tlsWith(t), map[string]string{portproxy.EnvAuthorizationHeader: "Bearer " + staticToken}},
	} {
		for _, f := range formsFor("") {
			hdr := map[string]string{}
			for k, v := range f.header {
				hdr[k] = v
			}
			for k, v := range tc.authHdr {
				hdr[k] = v
			}
			if code, _, body := m.httpDo(t, tc.tlsCfg, http.MethodGet, f.path, f.host, "", hdr); code != http.StatusOK || body != "daemon" {
				t.Errorf("%s (%s): got %d %q, want 200 daemon", tc.name, f.name, code, body)
			}
		}
	}

	// Anonymous with -authz-policy-file and no authenticator.
	anon := startAuthMainWithPolicy(t, "bindings: [{members: [anonymous], atespaces: [ate-env]}]\n", "-port-proxy-atespaces=*")
	wantAnon := fmt.Sprintf("principal %q may not use atespace %q", apiservice.PrincipalAnonymous, "team-b")
	for _, f := range formsFor("team-b") {
		code, _, body := anon.httpDo(t, anon.tlsWith(t), http.MethodGet, f.path, f.host, "", f.header)
		if code != http.StatusForbidden || strings.TrimSpace(body) != wantAnon {
			t.Errorf("anonymous denied (%s): got %d %q, want 403 %q", f.name, code, strings.TrimSpace(body), wantAnon)
		}
	}
	if n := anon.router.AcceptedConns(); n != 0 {
		t.Errorf("anonymous router accepted %d connection(s) for denied calls, want 0", n)
	}
	for _, f := range formsFor("") {
		hdr := map[string]string{"Authorization": "Bearer daemon-tok"}
		for k, v := range f.header {
			hdr[k] = v
		}
		if code, _, body := anon.httpDo(t, anon.tlsWith(t), http.MethodGet, f.path, f.host, "", hdr); code != http.StatusOK || body != "daemon" {
			t.Errorf("anonymous allowed (%s): got %d %q, want 200 daemon", f.name, code, body)
		}
	}
	seenAnon := anon.daemonSaw()
	if len(seenAnon) != 3 {
		t.Fatalf("anonymous allowed daemon saw %d requests, want 3", len(seenAnon))
	}
	for _, got := range seenAnon {
		if got != "Bearer daemon-tok" {
			t.Errorf("anonymous allowed daemon saw Authorization %q, want %q", got, "Bearer daemon-tok")
		}
	}
}

// TestCA10CapabilityAuthorizedAsStaticToken checks CA-10 through main: a
// port capability is authorized as token:static on each use, so a bound
// atespace passes, an unbound atespace gets 403 naming token:static before
// any dial, and removing token:static from the policy revokes the
// unexpired capability on its next use.
func TestCA10CapabilityAuthorizedAsStaticToken(t *testing.T) {
	if runAsMain() {
		return
	}
	policy := `bindings:
  - members: [token:static]
    atespaces: [ate-env]
  - members: ["mtls:` + trainerID + `"]
    atespaces: [ate-env, team-b]
`
	m := startMTLSMainWithPolicy(t, true, policy, "-port-proxy-atespaces=*")
	hits := registerWSEchoDaemon(m.router, "env1", 8000)

	capAteEnv := portproxy.Capability(staticToken, "ate-env", "env1", 8000, time.Now().Add(time.Hour))
	capTeamB := portproxy.Capability(staticToken, "team-b", "env1", 8000, time.Now().Add(time.Hour))
	capExpiredTeamB := portproxy.Capability(staticToken, "team-b", "env1", 8000, time.Now().Add(-time.Minute))

	// Denied before any dial when token:static is not bound to team-b, even
	// though mtls:trainer is bound to team-b and -port-proxy-atespaces=*.
	for name, tc := range map[string]struct{ path, host string }{
		"path form":     {"/v1alpha/atespaces/team-b/envs/env1/ports/8000/ws", ""},
		"hostname form": {"/ws", "8000-env1.team-b.ports.test"},
	} {
		code, body, conn, _ := m.dialWSUpgrade(t, m.tlsWith(t), tc.path, tc.host, map[string]string{
			"Authorization":             basicCapability(capTeamB),
			portproxy.EnvWakeWaitHeader: "5",
		})
		if conn != nil {
			conn.Close()
		}
		want := fmt.Sprintf("principal %q may not use atespace %q", apiservice.PrincipalStaticToken, "team-b")
		if code != http.StatusForbidden || strings.TrimSpace(body) != want {
			t.Errorf("capability on unbound team-b (%s): got %d %q, want 403 %q", name, code, strings.TrimSpace(body), want)
		}
	}
	// Expired capability targeting an unbound atespace gets 401 from the
	// caller check before the policy check runs.
	if code, _, conn, _ := m.dialWSUpgrade(t, m.tlsWith(t), "/v1alpha/atespaces/team-b/envs/env1/ports/8000/ws", "", map[string]string{
		"Authorization": basicCapability(capExpiredTeamB),
	}); code != http.StatusUnauthorized {
		if conn != nil {
			conn.Close()
		}
		t.Errorf("expired capability on unbound team-b: got %d, want 401 before policy", code)
	}
	if n := m.router.AcceptedConns(); n != 0 || hits.Load() != 0 {
		t.Errorf("refused capability dialed router=%d daemon=%d, want 0 and 0", n, hits.Load())
	}

	// Allowed when token:static is bound to ate-env (path and hostname forms).
	for name, tc := range map[string]struct{ path, host string }{
		"path form":     {"/v1alpha/envs/env1/ports/8000/ws", ""},
		"hostname form": {"/ws", "8000-env1.ports.test"},
	} {
		code, body, conn, _ := m.dialWSUpgrade(t, m.tlsWith(t), tc.path, tc.host, map[string]string{
			"Authorization": basicCapability(capAteEnv),
		})
		if conn != nil {
			conn.Close()
		}
		if code != http.StatusSwitchingProtocols {
			t.Fatalf("capability on bound ate-env (%s): got %d %q, want 101", name, code, body)
		}
	}

	// Removing token:static from ate-env revokes the still-unexpired capability
	// on its next use.
	replaceFile(t, m.policyFile, []byte("bindings:\n  - members: [\"mtls:"+trainerID+"\"]\n    atespaces: [ate-env]\n"))
	connsBefore := m.router.AcceptedConns()
	hitsBefore := hits.Load()
	code, body, conn, _ := m.dialWSUpgrade(t, m.tlsWith(t), "/v1alpha/envs/env1/ports/8000/ws", "", map[string]string{
		"Authorization": basicCapability(capAteEnv),
	})
	if conn != nil {
		conn.Close()
	}
	want := fmt.Sprintf("principal %q may not use atespace %q", apiservice.PrincipalStaticToken, "ate-env")
	if code != http.StatusForbidden || strings.TrimSpace(body) != want {
		t.Errorf("capability after binding removed: got %d %q, want 403 %q", code, strings.TrimSpace(body), want)
	}
	if m.router.AcceptedConns() != connsBefore || hits.Load() != hitsBefore {
		t.Errorf("revoked capability dialed router (%d -> %d) or daemon (%d -> %d)",
			connsBefore, m.router.AcceptedConns(), hitsBefore, hits.Load())
	}
}

// TestCA39OpenWebSocketOutlivesBindingRemoval checks CA-39 through main: a
// port-proxy WebSocket that is open when a policy reload removes its
// binding stays open until it ends, and the next request of that principal
// gets 403. Covers both mTLS and port-capability (token:static) WebSockets.
func TestCA39OpenWebSocketOutlivesBindingRemoval(t *testing.T) {
	if runAsMain() {
		return
	}
	m := startMTLSMainWithPolicy(t, true, trainerPolicy)
	registerWSEchoDaemon(m.router, "env1", 8000)

	trainerTLS := m.tlsWith(t, m.clientCA.ClientBundle(t, trainerID))
	capAteEnv := portproxy.Capability(staticToken, "ate-env", "env1", 8000, time.Now().Add(time.Hour))

	// Open two WebSockets before removing the bindings.
	code, body, certConn, certBR := m.dialWSUpgrade(t, trainerTLS, "/v1alpha/envs/env1/ports/8000/ws", "", nil)
	if code != http.StatusSwitchingProtocols {
		t.Fatalf("mTLS WebSocket before reload: got %d %q, want 101", code, body)
	}
	defer certConn.Close()

	code, body, capConn, capBR := m.dialWSUpgrade(t, m.tlsWith(t), "/v1alpha/envs/env1/ports/8000/ws", "", map[string]string{
		"Authorization": basicCapability(capAteEnv),
	})
	if code != http.StatusSwitchingProtocols {
		t.Fatalf("capability WebSocket before reload: got %d %q, want 101", code, body)
	}
	defer capConn.Close()

	exchange := func(label string, conn net.Conn, br *bufio.Reader, msg string) {
		t.Helper()
		if _, err := io.WriteString(conn, msg+"\n"); err != nil {
			t.Fatalf("%s write %q: %v", label, msg, err)
		}
		got, err := br.ReadString('\n')
		if err != nil || got != "re:"+msg+"\n" {
			t.Fatalf("%s read = %q, %v; want %q", label, got, err, "re:"+msg+"\n")
		}
	}
	exchange("mTLS before reload", certConn, certBR, "before-mtls")
	exchange("capability before reload", capConn, capBR, "before-cap")

	// Remove both bindings via a policy reload.
	replaceFile(t, m.policyFile, []byte("bindings: [{members: [anonymous], atespaces: [team-z]}]\n"))

	// The next request of each principal gets 403.
	wantCert := fmt.Sprintf("principal %q may not use atespace %q", "mtls:"+trainerID, "ate-env")
	if code, _, respBody := m.httpDo(t, trainerTLS, http.MethodGet, "/v1alpha/envs/env1/ports/8000/hello", "", "", nil); code != http.StatusForbidden || strings.TrimSpace(respBody) != wantCert {
		t.Errorf("next HTTP request as mTLS after removal: got %d %q, want 403 %q", code, strings.TrimSpace(respBody), wantCert)
	}
	if wsCode, wsBody, c, _ := m.dialWSUpgrade(t, trainerTLS, "/v1alpha/envs/env1/ports/8000/ws", "", nil); wsCode != http.StatusForbidden || strings.TrimSpace(wsBody) != wantCert {
		if c != nil {
			c.Close()
		}
		t.Errorf("next WebSocket as mTLS after removal: got %d %q, want 403 %q", wsCode, strings.TrimSpace(wsBody), wantCert)
	}
	wantTok := fmt.Sprintf("principal %q may not use atespace %q", apiservice.PrincipalStaticToken, "ate-env")
	if wsCode, wsBody, c, _ := m.dialWSUpgrade(t, m.tlsWith(t), "/v1alpha/envs/env1/ports/8000/ws", "", map[string]string{
		"Authorization": basicCapability(capAteEnv),
	}); wsCode != http.StatusForbidden || strings.TrimSpace(wsBody) != wantTok {
		if c != nil {
			c.Close()
		}
		t.Errorf("next WebSocket with capability after removal: got %d %q, want 403 %q", wsCode, strings.TrimSpace(wsBody), wantTok)
	}

	// Both already-open WebSockets stay open and keep flowing.
	exchange("mTLS after reload", certConn, certBR, "after-mtls")
	exchange("capability after reload", capConn, capBR, "after-cap")
}

// TestCA8ExtraServiceDeniedByServerOptions checks CA-8: a gRPC service
// registered next to apisvc.Register on grpcServerOptions is denied when
// authzRules has no entry for its methods.
func TestCA8ExtraServiceDeniedByServerOptions(t *testing.T) {
	policy := testcerts.WriteFile(t, t.TempDir(), "policy.yaml", []byte("bindings: [{members: [anonymous], atespaces: ['*']}]\n"))
	authz, err := apiservice.NewAuthorizer(policy, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpcServerOptions(apiservice.NewAuthenticator(nil, nil, false, nil, nil), authz, nil, false)...)
	type extraSvc interface{}
	unaryRan, streamRan := false, false
	srv.RegisterService(&grpc.ServiceDesc{
		ServiceName: "extra.v1.Health",
		HandlerType: (*extraSvc)(nil),
		Methods: []grpc.MethodDesc{{
			MethodName: "Check",
			Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
				req := new(ateenvv1alpha.GetServerInfoRequest)
				if err := dec(req); err != nil {
					return nil, err
				}
				if interceptor != nil {
					info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/extra.v1.Health/Check"}
					return interceptor(ctx, req, info, func(context.Context, any) (any, error) {
						unaryRan = true
						return &ateenvv1alpha.GetServerInfoRequest{}, nil
					})
				}
				unaryRan = true
				return &ateenvv1alpha.GetServerInfoRequest{}, nil
			},
		}},
		Streams: []grpc.StreamDesc{{
			StreamName: "Watch",
			Handler: func(any, grpc.ServerStream) error {
				streamRan = true
				return nil
			},
			ServerStreams: true,
		}},
	}, struct{}{})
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
	err = conn.Invoke(context.Background(), "/extra.v1.Health/Check", &ateenvv1alpha.GetServerInfoRequest{}, &ateenvv1alpha.GetServerInfoRequest{})
	if status.Code(err) != codes.PermissionDenied || unaryRan {
		t.Errorf("extra unary service: err = %v, ran = %v; want PermissionDenied and no handler", err, unaryRan)
	}
	s, err := conn.NewStream(context.Background(), &grpc.StreamDesc{StreamName: "Watch", ServerStreams: true}, "/extra.v1.Health/Watch")
	if err == nil {
		err = s.RecvMsg(&ateenvv1alpha.GetServerInfoRequest{})
	}
	if status.Code(err) != codes.PermissionDenied || streamRan {
		t.Errorf("extra stream service: err = %v, ran = %v; want PermissionDenied and no handler", err, streamRan)
	}
}
