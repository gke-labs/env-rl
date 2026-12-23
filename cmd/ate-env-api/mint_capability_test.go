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
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/internaltest/fakeoidc"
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

// mintThrough calls MintPortCapability on main at addr over tlsCfg, with
// authorization when it is not empty, for env1:8000 in atespace.
func mintThrough(t *testing.T, addr string, tlsCfg *tls.Config, authorization, atespace string) (*ateenvv1alpha.MintPortCapabilityResponse, error) {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx := context.Background()
	if authorization != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", authorization)
	}
	return ateenvv1alpha.NewEnvironmentServiceClient(conn).MintPortCapability(ctx, &ateenvv1alpha.MintPortCapabilityRequest{Id: "env1", Atespace: atespace, Port: 8000})
}

// TestCA60MintAuthenticatesAsCaller checks CA-60 through main: token:static,
// token:<name>, mtls: and oidc: callers each mint a capability that opens a
// WebSocket to env1:8000 in the header, path and hostname forms, and that
// authenticates as its minter: after the policy drops every binding of the
// four, each capability's next upgrade gets 403 naming its minter.
func TestCA60MintAuthenticatesAsCaller(t *testing.T) {
	if runAsMain() {
		return
	}
	iss := fakeoidc.New(t)
	m := startMTLSMainWithPolicy(t, true, `bindings:
  - members: [token:static, token:alice, "`+v2MTLS+`", "`+v2OIDC+`"]
    atespaces: [ate-env]
  - members: [token:static]
    atespaces: [team-b]
`, "-oidc-config-file="+oidcConfigFile(t, iss), "-auth-tokens-file="+writeNamedTokens(t), "-port-capability-key-file="+portCapKeyFile(t))
	registerWSEchoDaemon(m.router, "env1", 8000)
	callers := map[string]struct {
		tls           *tls.Config
		authorization string
	}{
		apiservice.PrincipalStaticToken: {m.tlsWith(t), "Bearer " + staticToken},
		"token:alice":                   {m.tlsWith(t), "Bearer " + aliceToken},
		v2MTLS:                          {m.tlsWith(t, m.clientCA.ClientBundle(t, trainerID)), ""},
		v2OIDC:                          {m.tlsWith(t), "Bearer " + iss.Sign(t, fakeoidc.RSAKey, idClaims(iss, nil))},
	}
	type form struct {
		path, host string
		header     map[string]string
	}
	forms := map[string]form{
		"header form":   {"/ws", "", map[string]string{portproxy.EnvIDHeader: "env1", portproxy.EnvPortHeader: "8000"}},
		"path form":     {"/v1alpha/envs/env1/ports/8000/ws", "", nil},
		"hostname form": {"/ws", "8000-env1.ate-env.ports.test", nil},
	}
	caps := map[string]string{}
	for principal, c := range callers {
		resp, err := mintThrough(t, m.addr, c.tls, c.authorization, "")
		if err != nil {
			t.Fatalf("%s: MintPortCapability: %v", principal, err)
		}
		caps[principal] = resp.GetCapability()
		for name, f := range forms {
			header := map[string]string{"Authorization": basicCapability(resp.GetCapability())}
			for k, v := range f.header {
				header[k] = v
			}
			code, body, conn, _ := m.dialWSUpgrade(t, m.tlsWith(t), f.path, f.host, header)
			if conn != nil {
				conn.Close()
			}
			if code != http.StatusSwitchingProtocols {
				t.Errorf("%s capability (%s): got %d %q, want 101", principal, name, code, strings.TrimSpace(body))
			}
		}
	}
	// The default -port-proxy-atespaces is ate-env, thus a bound caller
	// gets FailedPrecondition for team-b (CA-72).
	if _, err := mintThrough(t, m.addr, m.tlsWith(t), "Bearer "+staticToken, "team-b"); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "-port-proxy-atespaces") {
		t.Errorf("token:static on team-b outside -port-proxy-atespaces: %v, want FailedPrecondition that names the flag", err)
	}
	replaceFile(t, m.policyFile, []byte("bindings:\n  - members: [token:bob]\n    atespaces: [ate-env]\n"))
	for principal, capability := range caps {
		code, body := m.wsUpgrade(t, "/v1alpha/envs/env1/ports/8000/ws", "", capability)
		want := fmt.Sprintf("principal %q may not use atespace %q", principal, "ate-env")
		if code != http.StatusForbidden || body != want {
			t.Errorf("%s capability after its binding is removed: got %d %q, want 403 %q", principal, code, body, want)
		}
	}
}

// TestCA62MintLongPrincipal checks CA-62 through main: an OIDC caller whose
// principal is 1024 bytes mints, and one of 1025 bytes gets
// FailedPrecondition and no capability.
func TestCA62MintLongPrincipal(t *testing.T) {
	if runAsMain() {
		return
	}
	iss := fakeoidc.New(t)
	m := startAuthMain(t, "-oidc-config-file="+oidcConfigFile(t, iss), "-port-capability-key-file="+portCapKeyFile(t))
	prefix := len("oidc:cluster:")
	for length, want := range map[int]codes.Code{1024: codes.OK, 1025: codes.FailedPrecondition} {
		sub := strings.Repeat("s", length-prefix)
		token := iss.Sign(t, fakeoidc.RSAKey, idClaims(iss, map[string]any{"sub": sub}))
		resp, err := mintThrough(t, m.addr, m.tlsWith(t), "Bearer "+token, "")
		if status.Code(err) != want || (want != codes.OK && (resp != nil || !strings.Contains(status.Convert(err).Message(), "1024"))) {
			t.Errorf("principal of %d bytes: got %v, %v; want %v (naming 1024 bytes)", length, resp, err, want)
		}
	}
}

// TestCA77MintedCapabilityNotLogged checks CA-77: no log line of main
// carries a minted capability or its MAC, on a mint, a use, a refused use
// (401 on another port, 403 after the binding goes) and a refused mint, and
// no span attribute, event or status of the gRPC server carries it.
func TestCA77MintedCapabilityNotLogged(t *testing.T) {
	if runAsMain() {
		return
	}
	m := startMTLSMainWithPolicy(t, true, trainerPolicy, "-port-capability-key-file="+portCapKeyFile(t))
	registerWSEchoDaemon(m.router, "env1", 8000)
	resp, err := mintThrough(t, m.addr, m.tlsWith(t), "Bearer "+staticToken, "")
	if err != nil {
		t.Fatal(err)
	}
	capability := resp.GetCapability()
	if code, body := m.wsUpgrade(t, "/v1alpha/envs/env1/ports/8000/ws", "", capability); code != http.StatusSwitchingProtocols {
		t.Errorf("use: got %d %q, want 101", code, body)
	}
	if code, body := m.wsUpgrade(t, "/v1alpha/envs/env1/ports/8001/ws", "", capability); code != http.StatusUnauthorized {
		t.Errorf("use on another port: got %d %q, want 401", code, body)
	}
	if _, err := mintThrough(t, m.addr, m.tlsWith(t), "Bearer "+staticToken, "team-b"); status.Code(err) != codes.PermissionDenied {
		t.Errorf("mint on an unbound atespace: %v, want PermissionDenied", err)
	}
	replaceFile(t, m.policyFile, []byte("bindings:\n  - members: [token:bob]\n    atespaces: [ate-env]\n"))
	if code, body := m.wsUpgrade(t, "/v1alpha/envs/env1/ports/8000/ws", "", capability); code != http.StatusForbidden {
		t.Errorf("use after the binding goes: got %d %q, want 403", code, body)
	}
	mac := capability[strings.LastIndex(capability, ".")+1:]
	logs := m.proc.logs()
	if !strings.Contains(logs, "denied principal") {
		t.Fatalf("main logged no denial, thus the check below proves nothing:\n%s", logs)
	}
	if strings.Contains(logs, mac) {
		t.Errorf("main logged the capability's MAC:\n%s", logs)
	}

	// Spans of the gRPC server, with the tracing of -enable-tracing, and
	// the log of the handler in this process.
	rec := tracetest.NewSpanRecorder()
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(prev) })
	var logBuf bytes.Buffer
	log.SetOutput(&logBuf)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	keys, err := apiservice.NewPortCapabilityKeysFromFile(portCapKeyFile(t), log.Printf)
	if err != nil {
		t.Fatal(err)
	}
	token, err := apiservice.NewBearerAuth(staticToken)
	if err != nil {
		t.Fatal(err)
	}
	apisvc := apiservice.New(nil, "", "")
	apisvc.Info.PortProxy = true
	apisvc.PortProxyAtespaces = []string{"ate-env"}
	apisvc.PortCapabilityKeys = keys
	srv := grpc.NewServer(grpcServerOptions(apiservice.NewAuthenticator(token, nil, false, nil, keys), nil, nil, true)...)
	apisvc.Register(srv)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+staticToken)
	client := ateenvv1alpha.NewEnvironmentServiceClient(conn)
	inProc, err := client.MintPortCapability(ctx, &ateenvv1alpha.MintPortCapabilityRequest{Id: "env1", Port: 8000})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.MintPortCapability(ctx, &ateenvv1alpha.MintPortCapabilityRequest{Id: "env1", Atespace: "team-b", Port: 8000}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("in-process mint outside -port-proxy-atespaces: %v, want FailedPrecondition", err)
	}
	srv.GracefulStop()
	inProcMAC := inProc.GetCapability()[strings.LastIndex(inProc.GetCapability(), ".")+1:]
	spans := rec.Ended()
	if len(spans) == 0 {
		t.Fatal("the gRPC server ended no span, thus the check below proves nothing")
	}
	for _, s := range spans {
		var texts []string
		texts = append(texts, s.Name(), s.Status().Description)
		for _, a := range s.Attributes() {
			texts = append(texts, a.Value.Emit())
		}
		for _, ev := range s.Events() {
			texts = append(texts, ev.Name)
			for _, a := range ev.Attributes {
				texts = append(texts, a.Value.Emit())
			}
		}
		for _, text := range texts {
			if strings.Contains(text, inProcMAC) {
				t.Errorf("span %q carries the capability's MAC in %q", s.Name(), text)
			}
		}
	}
	if strings.Contains(logBuf.String(), inProcMAC) {
		t.Errorf("the handler logged the capability's MAC:\n%s", logBuf.String())
	}
}
