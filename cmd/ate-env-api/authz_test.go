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
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/apiservice"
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
// from it, and the port proxy has no Authorize.
func TestCA11NoPolicyAllowsAll(t *testing.T) {
	{
		srv := grpc.NewServer(grpcServerOptions(apiservice.NewAuthenticator(nil, false, nil), nil, nil, false)...)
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
	if opts := portProxyOptions(portproxy.Options{}, apiservice.New(nil, "127.0.0.1:1", ""), apiservice.NewAuthenticator(tok, false, nil), nil); opts.Authorize != nil {
		t.Error("without a policy the port proxy has an Authorize")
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

// httpStatus sends an HTTP request to the main of m with tlsCfg and header
// and returns its status code.
func (m *mtlsMain) httpStatus(t *testing.T, tlsCfg *tls.Config, method, path, host, body string, header map[string]string) int {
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
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: tlsCfg, DisableKeepAlives: true}}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode
}

// TestCA41MCPRefusesCertAndOIDCBeforePolicyCheck checks CA-41 for MCP
// through main with -authz-policy-file: an mtls: principal gets 403, also
// one that the policy binds, and the router gets no connection; the static
// token gets the answer it gets without a policy; and gRPC checks the
// policy for the same certificate. The oidc: half is
// TestCA41RefusesCertAndOIDCPrincipals in internal/apiservice, because no
// OIDC authenticator exists yet.
func TestCA41MCPRefusesCertAndOIDCBeforePolicyCheck(t *testing.T) {
	if runAsMain() {
		return
	}
	m := startMTLSMainWithPolicy(t, true, trainerPolicy)
	trainer := m.tlsWith(t, m.clientCA.ClientBundle(t, trainerID))
	const initialize = `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}`
	mcpHeader := map[string]string{"Content-Type": "application/json", "Accept": "application/json, text/event-stream"}
	if got := m.httpStatus(t, trainer, http.MethodPost, "/v1alpha/envs/env1/mcp", "", initialize, mcpHeader); got != http.StatusForbidden {
		t.Errorf("MCP with a bound certificate = %d, want 403", got)
	}
	if n := m.router.AcceptedConns(); n != 0 {
		t.Errorf("the router accepted %d connection(s), want 0", n)
	}
	tokenHeader := map[string]string{"Authorization": "Bearer " + staticToken}
	for k, v := range mcpHeader {
		tokenHeader[k] = v
	}
	if got := m.httpStatus(t, m.tlsWith(t), http.MethodPost, "/v1alpha/envs/env1/mcp", "", initialize, tokenHeader); got != http.StatusOK {
		t.Errorf("MCP with the static token = %d, want 200 as without a policy", got)
	}

	// gRPC checks the policy: the bound certificate passes, another fails.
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

	// Stream interceptor through main denies an unbound certificate before
	// dialing the router, and authz runs before unknown-field rejection.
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

// TestCA41PortProxyRefusesCertAndOIDCBeforePolicyCheck checks CA-41 for the
// three port-proxy forms through main with -authz-policy-file: an mtls:
// principal gets 403 before any wake or router dial, and the static token
// reaches the daemon as without a policy.
func TestCA41PortProxyRefusesCertAndOIDCBeforePolicyCheck(t *testing.T) {
	if runAsMain() {
		return
	}
	m := startMTLSMainWithPolicy(t, true, trainerPolicy)
	trainer := m.tlsWith(t, m.clientCA.ClientBundle(t, trainerID))
	forms := []struct {
		name, path, host string
		header           map[string]string
	}{
		{"header form", "/hello", "", map[string]string{portproxy.EnvIDHeader: "env1", portproxy.EnvPortHeader: "8000", portproxy.EnvWakeWaitHeader: "5"}},
		{"path form", "/v1alpha/envs/env1/ports/8000/hello", "", map[string]string{portproxy.EnvWakeWaitHeader: "5"}},
		{"hostname form", "/hello", "8000-env1.ports.test", map[string]string{portproxy.EnvWakeWaitHeader: "5"}},
	}
	for _, f := range forms {
		if got := m.httpStatus(t, trainer, http.MethodGet, f.path, f.host, "", f.header); got != http.StatusForbidden {
			t.Errorf("%s with a bound certificate = %d, want 403", f.name, got)
		}
		wsHeader := map[string]string{"Connection": "Upgrade", "Upgrade": "websocket"}
		for k, v := range f.header {
			wsHeader[k] = v
		}
		if got := m.httpStatus(t, trainer, http.MethodGet, f.path, f.host, "", wsHeader); got != http.StatusForbidden {
			t.Errorf("%s WebSocket upgrade with a bound certificate = %d, want 403", f.name, got)
		}
	}
	if n := m.router.AcceptedConns(); n != 0 {
		t.Errorf("the router accepted %d connection(s) for refused requests, want 0", n)
	}
	if seen := m.daemonSaw(); len(seen) != 0 {
		t.Errorf("the daemon got %d request(s), want 0", len(seen))
	}
	for _, f := range forms {
		h := map[string]string{portproxy.EnvAuthorizationHeader: "Bearer " + staticToken}
		for k, v := range f.header {
			h[k] = v
		}
		if got := m.httpStatus(t, m.tlsWith(t), http.MethodGet, f.path, f.host, "", h); got != http.StatusOK {
			t.Errorf("%s with the static token = %d, want 200 as without a policy", f.name, got)
		}
	}
	if n := len(m.daemonSaw()); n != len(forms) {
		t.Errorf("the daemon got %d request(s) with the static token, want %d", n, len(forms))
	}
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
	srv := grpc.NewServer(grpcServerOptions(apiservice.NewAuthenticator(nil, false, nil), authz, nil, false)...)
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
