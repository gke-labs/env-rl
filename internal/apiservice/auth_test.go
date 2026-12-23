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
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/apiservice"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

func TestBearerAuthFromFileValidation(t *testing.T) {
	if _, err := apiservice.NewBearerAuth(""); err == nil {
		t.Fatal("NewBearerAuth with empty token: want error, got nil")
	}
	if _, err := apiservice.NewBearerAuthFromFile(""); err == nil {
		t.Fatal("NewBearerAuthFromFile with empty path: want error, got nil")
	}
	if _, err := apiservice.NewBearerAuthFromFile(filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Fatal("NewBearerAuthFromFile with missing file: want error, got nil")
	}
	emptyFile := filepath.Join(t.TempDir(), "empty")
	if err := os.WriteFile(emptyFile, []byte("  \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := apiservice.NewBearerAuthFromFile(emptyFile); err == nil {
		t.Fatal("NewBearerAuthFromFile with whitespace-only file: want error, got nil")
	}
}

func TestBearerAuthGRPCAndHTTP(t *testing.T) {
	tokFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokFile, []byte("initial-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	auth, err := apiservice.NewBearerAuthFromFile(tokFile)
	if err != nil {
		t.Fatalf("NewBearerAuthFromFile: %v", err)
	}

	te := newFullTestEnv(t)
	grpcServer := grpc.NewServer(
		grpc.UnaryInterceptor(apiservice.NewAuthenticator(auth, nil, false, nil, nil).UnaryInterceptor()),
		grpc.StreamInterceptor(apiservice.NewAuthenticator(auth, nil, false, nil, nil).StreamInterceptor()),
	)
	ateenvv1alpha.RegisterEnvironmentServiceServer(grpcServer, te.srv)
	ateenvv1alpha.RegisterProcessServiceServer(grpcServer, te.srv)
	ateenvv1alpha.RegisterFileSystemServiceServer(grpcServer, te.srv)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go grpcServer.Serve(lis)
	t.Cleanup(grpcServer.Stop)

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })

	envClient := ateenvv1alpha.NewEnvironmentServiceClient(conn)
	fsClient := ateenvv1alpha.NewFileSystemServiceClient(conn)

	// 1. Unary RPC without bearer token -> Unauthenticated.
	_, err = envClient.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "auth-env"})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("unary without token: got %v, want Unauthenticated", err)
	}

	// 2. Unary RPC with wrong bearer token -> Unauthenticated.
	wrongCtx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer wrong-token")
	_, err = envClient.CreateEnvironment(wrongCtx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "auth-env"})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("unary with wrong token: got %v, want Unauthenticated", err)
	}

	// 3. Unary RPC with valid bearer token -> succeeds.
	validCtx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer initial-secret")
	if _, err := envClient.CreateEnvironment(validCtx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "auth-env"}); err != nil {
		t.Fatalf("unary with valid token: %v", err)
	}

	// 4. Streaming RPC without bearer token -> Unauthenticated.
	envCtx := metadata.AppendToOutgoingContext(context.Background(), "x-env-id", "auth-env", "x-env-atespace", "ate-env")
	stream, err := fsClient.ReadFile(envCtx, &ateenvv1alpha.ReadFileRequest{Path: "/missing"})
	if err == nil {
		_, err = stream.Recv()
	}
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("stream without token: got %v, want Unauthenticated", err)
	}

	// 5. Token rotation on disk is picked up without recreating BearerAuth.
	replaceFile(t, tokFile, "rotated-secret\n")
	if _, err := envClient.GetEnvironment(validCtx, &ateenvv1alpha.GetEnvironmentRequest{Id: "auth-env"}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("old token after rotation: got %v, want Unauthenticated", err)
	}
	rotatedCtx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer rotated-secret")
	if _, err := envClient.GetEnvironment(rotatedCtx, &ateenvv1alpha.GetEnvironmentRequest{Id: "auth-env"}); err != nil {
		t.Fatalf("rotated token: %v", err)
	}

	// 6. HTTP middleware enforces Bearer token while leaving unwrapped /healthz open.
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "ok\n")
	})
	mux.Handle("/v1alpha/envs/{id}/mcp", apiservice.NewAuthenticator(auth, nil, false, nil, nil).WrapHTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "mcp-ok")
	})))
	httpSrv := httptest.NewServer(mux)
	t.Cleanup(httpSrv.Close)

	res, err := http.Get(httpSrv.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("/healthz status = %d, want 200", res.StatusCode)
	}

	res, err = http.Post(httpSrv.URL+"/v1alpha/envs/auth-env/mcp", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("MCP without token: status = %d, want 401", res.StatusCode)
	}
	if got := res.Header.Get("WWW-Authenticate"); got != "Bearer" {
		t.Fatalf("WWW-Authenticate = %q, want Bearer", got)
	}

	req, err := http.NewRequest(http.MethodPost, httpSrv.URL+"/v1alpha/envs/auth-env/mcp", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer rotated-secret")
	res, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("MCP with valid token: status = %d, want 200", res.StatusCode)
	}
}

// replaceFile puts a new file with content at path, the way a Secret update
// does: write a new file, then rename it over the old one.
func replaceFile(t *testing.T, path, content string) {
	t.Helper()
	tmp := path + ".new"
	if err := os.WriteFile(tmp, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}

// The token file is read again only when its stat changes, not on each check.
func TestBearerAuthTokenFileCache(t *testing.T) {
	tokFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokFile, []byte("aaaa\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	auth, err := apiservice.NewBearerAuthFromFile(tokFile)
	if err != nil {
		t.Fatal(err)
	}
	accepts := func(tok string) bool { return auth.Check("Bearer "+tok) == nil }
	fi, err := os.Stat(tokFile)
	if err != nil {
		t.Fatal(err)
	}
	mtime := fi.ModTime()

	// A rewrite in place that keeps the size and the modification time is
	// not seen: the stat is what tells a change, and no read happens.
	if err := os.WriteFile(tokFile, []byte("bbbb\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(tokFile, mtime, mtime); err != nil {
		t.Fatal(err)
	}
	if !accepts("aaaa") || accepts("bbbb") {
		t.Fatal("an unchanged stat must serve the cached token")
	}

	// A new modification time is a change.
	later := mtime.Add(time.Second)
	if err := os.Chtimes(tokFile, later, later); err != nil {
		t.Fatal(err)
	}
	if accepts("aaaa") || !accepts("bbbb") {
		t.Fatal("a new modification time must load the new token")
	}

	// Another file in its place is a change, with the same size and time.
	replaceFile(t, tokFile, "cccc\n")
	if err := os.Chtimes(tokFile, later, later); err != nil {
		t.Fatal(err)
	}
	if accepts("bbbb") || !accepts("cccc") {
		t.Fatal("a replaced file must load the new token")
	}

	// A missing file fails the check; the cached token does not hide it.
	if err := os.Remove(tokFile); err != nil {
		t.Fatal(err)
	}
	err = auth.Check("Bearer cccc")
	if status.Code(err) != codes.Internal {
		t.Fatalf("missing token file: got %v, want Internal", err)
	}
	// The caller does not learn where the token file is; the server logs it.
	if msg := status.Convert(err).Message(); msg != "internal error" || strings.Contains(msg, tokFile) {
		t.Fatalf("missing token file: message %q, want %q", msg, "internal error")
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/v1alpha/envs/e/mcp", nil)
	req.Header.Set("Authorization", "Bearer cccc")
	apiservice.NewAuthenticator(auth, nil, false, nil, nil).WrapHTTP(http.NotFoundHandler()).ServeHTTP(rec, req)
	if body := rec.Body.String(); rec.Code != http.StatusInternalServerError || strings.TrimSpace(body) != "internal error" || strings.Contains(body, tokFile) {
		t.Fatalf("missing token file over HTTP: %d %q, want 500 %q", rec.Code, body, "internal error")
	}
}

func TestBearerAuthHeaderParsing(t *testing.T) {
	auth, err := apiservice.NewBearerAuth("tok")
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range []string{"Bearer tok", "bearer tok", "BEARER tok", "Bearer\ttok", "  Bearer   tok  "} {
		if err := auth.Check(h); err != nil {
			t.Errorf("Check(%q) = %v, want nil", h, err)
		}
	}
	for _, h := range []string{"", "Bearer", "Bearer ", "Bearertok", "Basic tok", "Bearer other", "tok"} {
		if err := auth.Check(h); status.Code(err) != codes.Unauthenticated {
			t.Errorf("Check(%q) = %v, want Unauthenticated", h, err)
		}
	}
}

// fakeServerStream is a ServerStream with a context, for an interceptor that
// only reads it.
type fakeServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s fakeServerStream) Context() context.Context { return s.ctx }

// TestAuthenticatorStreamPrincipal checks CA-13 on a server-streaming call:
// the stream interceptor gives the handler a stream whose context carries
// the principal, token:static for the static token.
func TestAuthenticatorStreamPrincipal(t *testing.T) {
	token, err := apiservice.NewBearerAuth("tok")
	if err != nil {
		t.Fatal(err)
	}
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer tok"))
	var got string
	err = apiservice.NewAuthenticator(token, nil, false, nil, nil).StreamInterceptor()(nil, fakeServerStream{ctx: ctx}, &grpc.StreamServerInfo{},
		func(_ any, ss grpc.ServerStream) error {
			got, _ = apiservice.PrincipalFromContext(ss.Context())
			return nil
		})
	if err != nil || got != apiservice.PrincipalStaticToken {
		t.Errorf("stream principal = %q, %v; want %q", got, err, apiservice.PrincipalStaticToken)
	}
}

func TestAuthenticatorRefusalLogNamesPeer(t *testing.T) {
	var buf bytes.Buffer
	prevOut := log.Writer()
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(prevOut) })

	// HTTP path (WrapHTTP): client certificate without SPIFFE ID logs RemoteAddr.
	req := httptest.NewRequest(http.MethodPost, "/v1alpha/envs/e/mcp", nil)
	req.RemoteAddr = "198.51.100.7:43210"
	req.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{{}}}
	rec := httptest.NewRecorder()
	apiservice.NewAuthenticator(nil, nil, true, nil, nil).WrapHTTP(http.NotFoundHandler()).ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("HTTP status = %d, want 401", rec.Code)
	}
	if !strings.Contains(buf.String(), "198.51.100.7:43210") {
		t.Errorf("HTTP refusal log = %q, want peer address %q", buf.String(), "198.51.100.7:43210")
	}

	// gRPC path: client certificate next to Authorization logs peer.Addr.
	buf.Reset()
	validURI, err := url.Parse("spiffe://cluster.local/ns/rl/sa/trainer")
	if err != nil {
		t.Fatal(err)
	}
	ctx := peer.NewContext(context.Background(), &peer.Peer{
		Addr: &net.TCPAddr{IP: net.ParseIP("198.51.100.8"), Port: 54321},
		AuthInfo: credentials.TLSInfo{State: tls.ConnectionState{
			PeerCertificates: []*x509.Certificate{{URIs: []*url.URL{validURI}}},
		}},
	})
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", "Bearer tok"))
	_, err = apiservice.NewAuthenticator(nil, nil, true, nil, nil).UnaryInterceptor()(ctx, nil, &grpc.UnaryServerInfo{}, func(context.Context, any) (any, error) {
		return nil, nil
	})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("gRPC err = %v, want Unauthenticated", err)
	}
	if !strings.Contains(buf.String(), "198.51.100.8:54321") {
		t.Errorf("gRPC refusal log = %q, want peer address %q", buf.String(), "198.51.100.8:54321")
	}
}
