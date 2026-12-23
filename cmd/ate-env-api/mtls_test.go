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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/internaltest/fakerouter"
	"github.com/agent-substrate/env/internal/internaltest/testcerts"
	"github.com/agent-substrate/env/internal/portproxy"
	"github.com/agent-substrate/env/internal/routertls"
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

// trainerID is the SPIFFE ID of the test client certificates.
const trainerID = "spiffe://cluster.local/ns/rl/sa/trainer"

// staticToken is the -auth-token-file token of the tests.
const staticToken = "s3cret"

// defaultTestAuthzPolicy binds the test mTLS, OIDC and static-token
// principals of mtls_test.go and oidc_test.go to ate-env.
const defaultTestAuthzPolicy = `bindings:
  - members:
      - "mtls:spiffe://cluster.local/*"
      - "mtls:spiffe://cluster_1.local/*"
      - "oidc:cluster:*"
      - token:static
    atespaces: [ate-env]
`

// mtlsMain is main with TLS and an authenticator, such as
// -tls-client-ca-file, in a child process, in front of a daemon on port 8000
// of env1 that records the Authorization it gets.
type mtlsMain struct {
	addr       string
	serverCA   *testcerts.Authority
	clientCA   *testcerts.Authority
	caFile     string
	policyFile string
	router     *fakerouter.Router
	proc       *mainProcess

	mu   sync.Mutex
	seen []string // the Authorization of each request the daemon got
}

// startMTLSMain starts main with TLS, a client CA file that holds a new
// authority, the port proxy and its hostname form, defaultTestAuthzPolicy,
// and the static token when withToken is set.
func startMTLSMain(t *testing.T, withToken bool) *mtlsMain {
	t.Helper()
	return startMTLSMainWithPolicy(t, withToken, defaultTestAuthzPolicy)
}

// startMTLSMainWithPolicy is startMTLSMain with -authz-policy-file holding
// policy (when non-empty) and optional extra CLI flags.
func startMTLSMainWithPolicy(t *testing.T, withToken bool, policy string, extraArgs ...string) *mtlsMain {
	t.Helper()
	clientCA := testcerts.NewAuthority(t, "client CA")
	dir := t.TempDir()
	caFile := testcerts.WriteFile(t, dir, "client-ca.pem", clientCA.PEM)
	args := []string{"-tls-client-ca-file=" + caFile}
	if withToken {
		args = append(args, "-auth-token-file="+testcerts.WriteFile(t, dir, "token", []byte(staticToken+"\n")))
	}
	args = append(args, extraArgs...)
	m := startAuthMainWithPolicy(t, policy, args...)
	m.clientCA, m.caFile = clientCA, caFile
	return m
}

// startAuthMain starts main with TLS, the port proxy and its hostname form,
// defaultTestAuthzPolicy, and args, in front of the daemon of mtlsMain.
func startAuthMain(t *testing.T, args ...string) *mtlsMain {
	t.Helper()
	return startAuthMainWithPolicy(t, defaultTestAuthzPolicy, args...)
}

// startAuthMainWithPolicy is startAuthMain with -authz-policy-file holding
// policy when non-empty.
func startAuthMainWithPolicy(t *testing.T, policy string, args ...string) *mtlsMain {
	t.Helper()
	m := &mtlsMain{serverCA: testcerts.NewAuthority(t, "server CA")}
	dir := t.TempDir()
	certFile, keyFile := writePair(t, dir, "serving", m.serverCA.Server(t, apiServerName))
	router := fakerouter.New()
	m.router = router
	router.RegisterPort("env1", 8000, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		m.seen = append(m.seen, r.Header.Get("Authorization"))
		m.mu.Unlock()
		io.WriteString(w, "daemon")
	}))
	routerAddr, stopRouter := router.Serve()
	t.Cleanup(stopRouter)
	full := append([]string{
		"-listen=127.0.0.1:0",
		"-ateapi=" + startControl(t),
		"-atenet=" + routerAddr,
		"-atenet-connect=" + routerAddr,
		"-port-proxy-host-suffix=ports.test",
		"-tls-cert-file=" + certFile,
		"-tls-key-file=" + keyFile,
	}, args...)
	if policy != "" {
		m.policyFile = testcerts.WriteFile(t, dir, "policy.yaml", []byte(policy))
		full = append(full, "-authz-policy-file="+m.policyFile)
	}
	m.proc = startMain(t, full...)
	m.addr = m.proc.addr
	return m
}

// daemonSaw returns the Authorization values the daemon got so far.
func (m *mtlsMain) daemonSaw() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.seen...)
}

// clientCert parses a PEM credential bundle.
func clientCert(t *testing.T, bundle []byte) tls.Certificate {
	t.Helper()
	cert, err := tls.X509KeyPair(bundle, bundle)
	if err != nil {
		t.Fatal(err)
	}
	return cert
}

// tlsWith trusts the server CA of m and presents the client certificates of
// bundles (none for a client without a certificate).
func (m *mtlsMain) tlsWith(t *testing.T, bundles ...[]byte) *tls.Config {
	t.Helper()
	cfg := clientTLS(m.serverCA)
	for _, b := range bundles {
		cfg.Certificates = append(cfg.Certificates, clientCert(t, b))
	}
	return cfg
}

// The routes that callAuth calls.
var authRoutes = []string{"grpc", "mcp", "port proxy header form", "port proxy path form", "port proxy hostname form", "healthz"}

// callAuth calls gRPC GetServerInfo, MCP initialize, the three port-proxy
// forms of env1:8000 and /healthz over TLS with tlsCfg, each on a new
// connection, with header on each HTTP request and the Authorization of
// header as gRPC metadata. It returns the gRPC code and each HTTP status by
// route name, and fails the test when a call gets no answer.
func callAuth(t *testing.T, addr string, tlsCfg *tls.Config, header map[string]string) map[string]string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	out := map[string]string{}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	gctx := ctx
	if v, ok := header["Authorization"]; ok {
		gctx = metadata.AppendToOutgoingContext(ctx, "authorization", v)
	}
	_, err = ateenvv1alpha.NewEnvironmentServiceClient(conn).GetServerInfo(gctx, &ateenvv1alpha.GetServerInfoRequest{})
	if c := status.Code(err); c != codes.OK && c != codes.Unauthenticated && c != codes.PermissionDenied {
		t.Fatalf("gRPC GetServerInfo: %v", err)
	}
	out["grpc"] = status.Code(err).String()

	client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{TLSClientConfig: tlsCfg, DisableKeepAlives: true}}
	do := func(name, method, path, host, body string, extra map[string]string) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, "https://"+addr+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if host != "" {
			req.Host = host
		}
		for k, v := range extra {
			req.Header.Set(k, v)
		}
		for k, v := range header {
			req.Header.Set(k, v)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		out[name] = strconv.Itoa(resp.StatusCode)
	}
	do("mcp", http.MethodPost, "/v1alpha/envs/env1/mcp", "", `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}`,
		map[string]string{"Content-Type": "application/json", "Accept": "application/json, text/event-stream"})
	do("port proxy header form", http.MethodGet, "/hello", "", "", map[string]string{portproxy.EnvIDHeader: "env1", portproxy.EnvPortHeader: "8000"})
	do("port proxy path form", http.MethodGet, "/v1alpha/envs/env1/ports/8000/hello", "", "", nil)
	do("port proxy hostname form", http.MethodGet, "/hello", "8000-env1.ports.test", "", nil)
	do("healthz", http.MethodGet, "/healthz", "", "", nil)
	return out
}

// wantAll is the answer of callAuth when each route but /healthz answers
// grpcCode and httpStatus.
func wantAll(grpcCode codes.Code, httpStatus int) map[string]string {
	out := map[string]string{"grpc": grpcCode.String(), "healthz": "200"}
	for _, r := range authRoutes[1:5] {
		out[r] = strconv.Itoa(httpStatus)
	}
	return out
}

func checkRoutes(t *testing.T, what string, got, want map[string]string) {
	t.Helper()
	for _, r := range authRoutes {
		if got[r] != want[r] {
			t.Errorf("%s: %s = %s, want %s", what, r, got[r], want[r])
		}
	}
}

// principalServer serves the gRPC server of grpcServerOptions with auth, an
// MCP-like route wrapped by auth.WrapHTTP, and a route that calls
// auth.AuthenticatePortProxy with X-Env-Authorization, over TLS with the
// client CAs of clientCAFile when it is set. Each answers the principal its
// handler got. It returns the address, the server CA and a function that
// calls the three routes with a client TLS config and an Authorization.
func principalServer(t *testing.T, auth *apiservice.Authenticator, clientCAFile string) (call func(cfg *tls.Config, authorization string) map[string]string, serverCA *testcerts.Authority) {
	t.Helper()
	serverCA = testcerts.NewAuthority(t, "server CA")
	certFile, keyFile := writePair(t, t.TempDir(), "serving", serverCA.Server(t, apiServerName))
	tlsCfg, err := routertls.ServingConfig(certFile, keyFile, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	if clientCAFile != "" {
		if err := routertls.VerifyClientCertificates(tlsCfg, clientCAFile, t.Logf); err != nil {
			t.Fatal(err)
		}
	}
	var mu sync.Mutex
	var grpcPrincipal string
	srv := grpc.NewServer(append(grpcServerOptions(auth, nil, nil, false),
		grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			p, _ := apiservice.PrincipalFromContext(ctx)
			mu.Lock()
			grpcPrincipal = p
			mu.Unlock()
			return handler(ctx, req)
		}))...)
	ateenvv1alpha.RegisterEnvironmentServiceServer(srv, stubEnvironments{})
	mux := http.NewServeMux()
	mux.Handle("/mcp", auth.WrapHTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, _ := apiservice.PrincipalFromContext(r.Context())
		io.WriteString(w, p)
	})))
	mux.HandleFunc("/portproxy", func(w http.ResponseWriter, r *http.Request) {
		p, err := auth.AuthenticatePortProxy(r, r.Header.Get(portproxy.EnvAuthorizationHeader))
		if err != nil {
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return
		}
		io.WriteString(w, p)
	})
	mux.Handle("/", srv)
	hs := newHTTPServer("127.0.0.1:0", mux, 0, tlsCfg)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go hs.ServeTLS(ln, "", "")
	t.Cleanup(func() { hs.Close() })
	addr := ln.Addr().String()

	call = func(cfg *tls.Config, authorization string) map[string]string {
		t.Helper()
		out := map[string]string{}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(credentials.NewTLS(cfg)))
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		gctx := ctx
		if authorization != "" {
			gctx = metadata.AppendToOutgoingContext(ctx, "authorization", authorization)
		}
		mu.Lock()
		grpcPrincipal = ""
		mu.Unlock()
		if _, err := ateenvv1alpha.NewEnvironmentServiceClient(conn).GetEnvironment(gctx, &ateenvv1alpha.GetEnvironmentRequest{Id: "e1"}); err != nil {
			out["grpc"] = status.Code(err).String()
		} else {
			mu.Lock()
			out["grpc"] = grpcPrincipal
			mu.Unlock()
		}
		client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{TLSClientConfig: cfg, DisableKeepAlives: true}}
		for path, h := range map[string]string{"/mcp": "Authorization", "/portproxy": portproxy.EnvAuthorizationHeader} {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+addr+path, nil)
			if err != nil {
				t.Fatal(err)
			}
			if authorization != "" {
				req.Header.Set(h, authorization)
			}
			resp, err := client.Do(req)
			if err != nil {
				t.Fatalf("%s: %v", path, err)
			}
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				out[path] = strconv.Itoa(resp.StatusCode)
			} else {
				out[path] = string(b)
			}
		}
		return out
	}
	return call, serverCA
}

// TestCA5MTLSPrincipal checks CA-5: through main with -tls-client-ca-file, a
// client certificate that chains to the bundle and has one spiffe:// URI SAN
// authenticates gRPC, MCP and the three port-proxy forms, and a client with
// no certificate gets Unauthenticated or 401. The principal that the gRPC
// interceptors, the MCP wrapper and the port proxy's Authenticate give such
// a request is mtls:<that URI>.
func TestCA5MTLSPrincipal(t *testing.T) {
	if runAsMain() {
		return
	}
	m := startMTLSMain(t, false)
	trainer := m.clientCA.ClientBundle(t, trainerID)
	checkRoutes(t, "certificate", callAuth(t, m.addr, m.tlsWith(t, trainer), nil), wantAll(codes.OK, http.StatusOK))
	checkRoutes(t, "no certificate", callAuth(t, m.addr, m.tlsWith(t), nil), wantAll(codes.Unauthenticated, http.StatusUnauthorized))

	ca := testcerts.NewAuthority(t, "client CA")
	call, serverCA := principalServer(t, apiservice.NewAuthenticator(nil, nil, true, nil, nil), testcerts.WriteFile(t, t.TempDir(), "ca.pem", ca.PEM))
	cfg := clientTLS(serverCA)
	cfg.Certificates = []tls.Certificate{clientCert(t, ca.ClientBundle(t, trainerID))}
	want := "mtls:" + trainerID
	for route, got := range call(cfg, "") {
		if got != want {
			t.Errorf("principal of %s = %q, want %q", route, got, want)
		}
	}
}

// mintClientBundle signs a client certificate with ca using custom validity
// and extended key usages, for negative handshake tests.
func mintClientBundle(t *testing.T, ca *testcerts.Authority, notBefore, notAfter time.Time, eku []x509.ExtKeyUsage, uri string) []byte {
	t.Helper()
	u, err := url.Parse(uri)
	if err != nil {
		t.Fatal(err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 62))
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		URIs:         []*url.URL{u},
		NotBefore:    notBefore,
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  eku,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.Cert, &key.PublicKey, ca.Key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	out := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	return append(out, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})...)
}

// TestCA5MTLSUntrustedCertFailsHandshake checks CA-5: a client certificate
// that does not chain to the bundle, lacks the clientAuth EKU, or is expired
// fails the TLS handshake, in TLS 1.2 and 1.3.
func TestCA5MTLSUntrustedCertFailsHandshake(t *testing.T) {
	if runAsMain() {
		return
	}
	m := startMTLSMain(t, false)
	other := testcerts.NewAuthority(t, "other CA")
	now := time.Now()
	cases := map[string][]byte{
		"other CA": other.ClientBundle(t, trainerID),
		"serverAuth EKU only": mintClientBundle(
			t, m.clientCA, now.Add(-time.Minute), now.Add(time.Hour),
			[]x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, trainerID,
		),
		"expired": mintClientBundle(
			t, m.clientCA, now.Add(-2*time.Hour), now.Add(-time.Hour),
			[]x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, trainerID,
		),
	}
	for name, bundle := range cases {
		for _, version := range []uint16{tls.VersionTLS12, tls.VersionTLS13} {
			cfg := m.tlsWith(t, bundle)
			cfg.MinVersion, cfg.MaxVersion = version, version
			conn, err := tls.Dial("tcp", m.addr, cfg)
			if err == nil {
				// In TLS 1.3 the server's alert arrives after the client's
				// handshake ends.
				conn.SetReadDeadline(time.Now().Add(5 * time.Second))
				_, err = conn.Read(make([]byte, 1))
				conn.Close()
			}
			if err == nil || !strings.Contains(err.Error(), "bad certificate") {
				t.Errorf("%s (%s): err = %v, want the server's bad_certificate alert", name, tls.VersionName(version), err)
			}
		}
	}
}

// TestCA5MTLSNoSPIFFEID checks CA-5: a verified client certificate with no
// URI SAN, a URI SAN that is not a valid SPIFFE ID (another scheme, empty or
// invalid trust domain, uppercase trust domain, port or empty port, user
// info, empty path, trailing slash, empty or dot path segments,
// percent-encoding, disallowed path characters, query, fragment, or over
// 2,048 bytes), or two URI SANs gets Unauthenticated on gRPC and 401 on MCP
// and the port proxy, also on a server with the static token.
func TestCA5MTLSNoSPIFFEID(t *testing.T) {
	if runAsMain() {
		return
	}
	m := startMTLSMain(t, true)
	maxPrefix := "spiffe://cluster.local/"
	maxID := maxPrefix + strings.Repeat("a", 2048-len(maxPrefix))
	overMaxID := maxID + "a"
	overTD := "spiffe://" + strings.Repeat("a", 256) + "/x"

	for name, uris := range map[string][]string{
		"no URI SAN":            nil,
		"https URI":             {"https://cluster.local/ns/rl/sa/trainer"},
		"no trust domain":       {"spiffe:///ns/rl/sa/trainer"},
		"uppercase":             {"spiffe://Cluster.local/ns/rl/sa/trainer"},
		"port":                  {"spiffe://cluster.local:443/ns/rl/sa/trainer"},
		"empty port":            {"spiffe://cluster.local:/ns/rl/sa/trainer"},
		"ipv6 trust domain":     {"spiffe://[::1]/ns/rl/sa/trainer"},
		"trust domain > 255":    {overTD},
		"user info":             {"spiffe://u@cluster.local/ns/rl/sa/trainer"},
		"empty user info":       {"spiffe://@cluster.local/ns/rl/sa/trainer"},
		"empty path":            {"spiffe://cluster.local"},
		"root slash":            {"spiffe://cluster.local/"},
		"trailing slash":        {"spiffe://cluster.local/ns/rl/sa/trainer/"},
		"empty segment":         {"spiffe://cluster.local/ns//sa/trainer"},
		"dot segment":           {"spiffe://cluster.local/ns/./sa/trainer"},
		"dotdot segment":        {"spiffe://cluster.local/ns/../sa/trainer"},
		"percent encoded char":  {"spiffe://cluster.local/ns/rl/sa/%74rainer"},
		"percent encoded slash": {"spiffe://cluster.local/ns/rl/sa/%2F"},
		"percent encoded space": {"spiffe://cluster.local/ns/rl/sa/%20"},
		"wildcard in path":      {"spiffe://cluster.local/ns/rl/sa/*"},
		"query":                 {"spiffe://cluster.local/ns/rl/sa/trainer?x=1"},
		"empty query":           {"spiffe://cluster.local/ns/rl/sa/trainer?"},
		"fragment":              {"spiffe://cluster.local/ns/rl/sa/trainer#x"},
		"over 2048 bytes":       {overMaxID},
		"two URI SANs":          {trainerID, "spiffe://cluster.local/ns/rl/sa/other"},
	} {
		got := callAuth(t, m.addr, m.tlsWith(t, m.clientCA.ClientBundleURIs(t, uris...)), nil)
		checkRoutes(t, name, got, wantAll(codes.Unauthenticated, http.StatusUnauthorized))
	}

	// Boundary valid SPIFFE IDs still authenticate: 2,048 bytes and mixed-case
	// path segments with allowed punctuation.
	for name, id := range map[string]string{
		"2048 bytes":      maxID,
		"mixed-case path": "spiffe://cluster_1.local/ns/RL/sa/Trainer-1_2.3",
	} {
		got := callAuth(t, m.addr, m.tlsWith(t, m.clientCA.ClientBundle(t, id)), nil)
		checkRoutes(t, name, got, wantAll(codes.OK, http.StatusOK))
	}
}

// TestCA5MTLSOptionalCert checks CA-5: with -tls-client-ca-file the listener
// requests a client certificate, a client with none completes the handshake
// and goes on to the static token, and with neither it gets Unauthenticated
// or 401.
func TestCA5MTLSOptionalCert(t *testing.T) {
	if runAsMain() {
		return
	}
	m := startMTLSMain(t, true)
	for _, version := range []uint16{tls.VersionTLS12, tls.VersionTLS13} {
		requested := false
		cfg := m.tlsWith(t)
		cfg.MinVersion, cfg.MaxVersion = version, version
		cfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			requested = true
			return &tls.Certificate{}, nil
		}
		conn, err := tls.Dial("tcp", m.addr, cfg)
		if err != nil {
			t.Fatalf("%s handshake without a certificate: %v", tls.VersionName(version), err)
		}
		conn.Close()
		if !requested {
			t.Errorf("%s: the listener requested no client certificate", tls.VersionName(version))
		}
	}
	checkRoutes(t, "token, no certificate", callAuth(t, m.addr, m.tlsWith(t), map[string]string{"Authorization": "Bearer " + staticToken}), wantAll(codes.OK, http.StatusOK))
	checkRoutes(t, "neither", callAuth(t, m.addr, m.tlsWith(t), nil), wantAll(codes.Unauthenticated, http.StatusUnauthorized))
}

// TestCA5MTLSClientCAReload checks CA-5: after the client CA file changes,
// the next handshake (including a resumed TLS 1.2 or 1.3 session) verifies
// against the new bundle, with no restart, and a change that does not parse
// or parses only in part keeps the last good bundle.
func TestCA5MTLSClientCAReload(t *testing.T) {
	if runAsMain() {
		return
	}
	m := startMTLSMain(t, false)
	next := testcerts.NewAuthority(t, "next client CA")
	oldCert, newCert := m.clientCA.ClientBundle(t, trainerID), next.ClientBundle(t, trainerID)
	// accepted reports whether a request with the certificate of bundle
	// reaches the daemon; a refused certificate fails the handshake.
	accepted := func(bundle []byte) bool {
		t.Helper()
		client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{TLSClientConfig: m.tlsWith(t, bundle), DisableKeepAlives: true}}
		resp, err := client.Get("https://" + m.addr + "/v1alpha/envs/env1/ports/8000/hello")
		if err != nil {
			if !strings.Contains(err.Error(), "bad certificate") {
				t.Fatalf("GET: %v, want an answer or the bad_certificate alert", err)
			}
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}
	if !accepted(oldCert) || accepted(newCert) {
		t.Fatal("before the change: want the old CA's certificate accepted and the new one's refused")
	}

	// Prime a resumable session for oldCert in TLS 1.2 and TLS 1.3, and verify
	// that each actually resumes before rotating the CA bundle.
	resumedCfgs := map[uint16]*tls.Config{}
	doHealthz := func(cfg *tls.Config) (didResume bool, err error) {
		conn, err := tls.Dial("tcp", m.addr, cfg)
		if err != nil {
			return false, err
		}
		defer conn.Close()
		conn.SetDeadline(time.Now().Add(5 * time.Second))
		didResume = conn.ConnectionState().DidResume
		if _, err := io.WriteString(conn, "GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"); err != nil {
			return didResume, err
		}
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			return didResume, err
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return didResume, nil
	}
	for _, version := range []uint16{tls.VersionTLS12, tls.VersionTLS13} {
		cfg := m.tlsWith(t, oldCert)
		cfg.MinVersion, cfg.MaxVersion = version, version
		cfg.ClientSessionCache = tls.NewLRUClientSessionCache(8)
		if _, err := doHealthz(cfg); err != nil {
			t.Fatalf("%s initial handshake: %v", tls.VersionName(version), err)
		}
		resumed, err := doHealthz(cfg)
		if err != nil {
			t.Fatalf("%s resumed handshake before rotation: %v", tls.VersionName(version), err)
		}
		if !resumed {
			t.Fatalf("%s: second handshake did not resume a session", tls.VersionName(version))
		}
		resumedCfgs[version] = cfg
	}

	replaceFile(t, m.caFile, next.PEM)
	if accepted(oldCert) || !accepted(newCert) {
		t.Fatal("after the change: want the new CA's certificate accepted and the old one's refused")
	}
	for _, version := range []uint16{tls.VersionTLS12, tls.VersionTLS13} {
		conn, err := tls.Dial("tcp", m.addr, resumedCfgs[version])
		if err == nil {
			if !conn.ConnectionState().DidResume {
				t.Errorf("%s after CA drop: expected a resumed session attempt", tls.VersionName(version))
			}
			// In TLS 1.3 the server's alert arrives after the client's
			// handshake ends; reading before writing avoids EPIPE hiding it.
			conn.SetReadDeadline(time.Now().Add(5 * time.Second))
			_, err = conn.Read(make([]byte, 1))
			conn.Close()
		}
		if err == nil || !strings.Contains(err.Error(), "bad certificate") {
			t.Errorf("%s resumed session after CA drop: err = %v, want bad_certificate", tls.VersionName(version), err)
		}
	}

	replaceFile(t, m.caFile, []byte("not PEM"))
	if !accepted(newCert) {
		t.Error("after a change that does not parse: the last good bundle is not kept")
	}
	// A file that parses only in part (a valid CA plus a truncated PEM block)
	// must keep the last good bundle rather than replacing it.
	partial := append(append([]byte(nil), m.clientCA.PEM...), next.PEM[:len(next.PEM)/2]...)
	replaceFile(t, m.caFile, partial)
	if !accepted(newCert) || accepted(oldCert) {
		t.Error("after a partial PEM bundle: want the last good bundle kept (new accepted, old refused)")
	}
}

// TestCA5ClientCANeedsTLS checks CA-5: -tls-client-ca-file without
// -tls-cert-file ends main before it listens.
func TestCA5ClientCANeedsTLS(t *testing.T) {
	if runAsMain() {
		return
	}
	ca := testcerts.WriteFile(t, t.TempDir(), "ca.pem", testcerts.NewAuthority(t, "client CA").PEM)
	const want = "-tls-client-ca-file needs -tls-cert-file and -tls-key-file"
	if out := exitMain(t, "-listen=127.0.0.1:0", "-tls-client-ca-file="+ca); !strings.Contains(out, want) {
		t.Errorf("output lacks %q:\n%s", want, out)
	}
}

// TestCA5MTLSAnyBundleCASignsAnyID checks CA-5: with two CAs in one bundle,
// certificates for one SPIFFE ID from each CA authenticate as one principal.
func TestCA5MTLSAnyBundleCASignsAnyID(t *testing.T) {
	if runAsMain() {
		return
	}
	a, b := testcerts.NewAuthority(t, "cluster a"), testcerts.NewAuthority(t, "cluster b")
	bundle := testcerts.WriteFile(t, t.TempDir(), "ca.pem", append(append([]byte(nil), a.PEM...), b.PEM...))
	call, serverCA := principalServer(t, apiservice.NewAuthenticator(nil, nil, true, nil, nil), bundle)
	want := "mtls:" + trainerID
	for name, ca := range map[string]*testcerts.Authority{"CA a": a, "CA b": b} {
		cfg := clientTLS(serverCA)
		cfg.Certificates = []tls.Certificate{clientCert(t, ca.ClientBundle(t, trainerID))}
		for route, got := range call(cfg, "") {
			if got != want {
				t.Errorf("%s: principal of %s = %q, want %q", name, route, got, want)
			}
		}
	}
}

// TestCA13StaticTokenPrincipal checks CA-13: the static token in
// Authorization (gRPC, MCP) or X-Env-Authorization (port proxy)
// authenticates as token:static, also on a server with client CAs, and a
// port capability authenticates as token:static.
func TestCA13StaticTokenPrincipal(t *testing.T) {
	if runAsMain() {
		return
	}
	token, err := apiservice.NewBearerAuth(staticToken)
	if err != nil {
		t.Fatal(err)
	}
	ca := testcerts.WriteFile(t, t.TempDir(), "ca.pem", testcerts.NewAuthority(t, "client CA").PEM)
	for name, clientCerts := range map[string]bool{"token only": false, "token and client CAs": true} {
		auth := apiservice.NewAuthenticator(token, nil, clientCerts, nil, nil)
		caFile := ""
		if clientCerts {
			caFile = ca
		}
		call, serverCA := principalServer(t, auth, caFile)
		for route, got := range call(clientTLS(serverCA), "Bearer "+staticToken) {
			if got != apiservice.PrincipalStaticToken {
				t.Errorf("%s: principal of %s = %q, want %q", name, route, got, apiservice.PrincipalStaticToken)
			}
		}
		capability := portproxy.Capability(staticToken, "ate-env", "env1", 8000, time.Now().Add(time.Minute))
		if got, err := auth.CheckCapability(capability, "ate-env", "env1", 8000); err != nil || got != apiservice.PrincipalStaticToken {
			t.Errorf("%s: capability principal = %q, %v; want %q", name, got, err, apiservice.PrincipalStaticToken)
		}
	}
}

// TestCA13PortProxyCertWithStaticTokenRefused checks CA-13: a port-proxy
// request with a client certificate whose Authorization, which the proxy
// would forward, is the static token gets 401 and does not reach the
// daemon, in each form.
func TestCA13PortProxyCertWithStaticTokenRefused(t *testing.T) {
	if runAsMain() {
		return
	}
	m := startMTLSMain(t, true)
	got := callAuth(t, m.addr, m.tlsWith(t, m.clientCA.ClientBundle(t, trainerID)), map[string]string{"Authorization": "Bearer " + staticToken})
	for _, r := range authRoutes[2:5] {
		if got[r] != "401" {
			t.Errorf("%s with a certificate and the static token in Authorization = %s, want 401", r, got[r])
		}
	}
	if seen := m.daemonSaw(); len(seen) != 0 {
		t.Errorf("the daemon got %q, want no request", seen)
	}
}

// TestCA13PortProxyForwardedStaticTokenRefused checks CA-13 without a client
// certificate: a request that authenticates with X-Env-Authorization and
// carries the static token in Authorization too, or in one element of it,
// gets 401 and does not reach the daemon. Another Authorization reaches the
// daemon unchanged.
func TestCA13PortProxyForwardedStaticTokenRefused(t *testing.T) {
	if runAsMain() {
		return
	}
	m := startMTLSMain(t, true)
	cfg := m.tlsWith(t)
	for _, v := range []string{"Bearer " + staticToken, "bearer  " + staticToken, staticToken, "Basic eDp5, Bearer " + staticToken} {
		got := callAuth(t, m.addr, cfg, map[string]string{portproxy.EnvAuthorizationHeader: "Bearer " + staticToken, "Authorization": v})
		for _, r := range authRoutes[2:5] {
			if got[r] != "401" {
				t.Errorf("%s with Authorization %q = %s, want 401", r, v, got[r])
			}
		}
	}
	if seen := m.daemonSaw(); len(seen) != 0 {
		t.Fatalf("the daemon got %q, want no request", seen)
	}
	got := callAuth(t, m.addr, cfg, map[string]string{portproxy.EnvAuthorizationHeader: "Bearer " + staticToken, "Authorization": "Bearer daemon-token"})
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

// TestCA14CertAndBearerRefused checks CA-14: a gRPC or MCP request with a
// client certificate and an Authorization gets Unauthenticated or 401, also
// when the Authorization is the static token.
func TestCA14CertAndBearerRefused(t *testing.T) {
	if runAsMain() {
		return
	}
	m := startMTLSMain(t, true)
	cfg := m.tlsWith(t, m.clientCA.ClientBundle(t, trainerID))
	for _, v := range []string{"Bearer " + staticToken, "Bearer wrong"} {
		got := callAuth(t, m.addr, cfg, map[string]string{"Authorization": v})
		if got["grpc"] != codes.Unauthenticated.String() || got["mcp"] != "401" {
			t.Errorf("certificate and Authorization %q: gRPC %s, MCP %s; want Unauthenticated and 401", v, got["grpc"], got["mcp"])
		}
	}
}

// TestCA14CertAndCapabilityRefused checks CA-14: a port-proxy request with a
// client certificate and X-Env-Authorization, or a port capability on a
// WebSocket upgrade, gets 401 and does not reach the daemon. Without the
// certificate the same capability passes.
func TestCA14CertAndCapabilityRefused(t *testing.T) {
	if runAsMain() {
		return
	}
	m := startMTLSMain(t, true)
	capability := portproxy.Capability(staticToken, "ate-env", "env1", 8000, time.Now().Add(time.Minute))
	basic := "Basic " + base64.StdEncoding.EncodeToString([]byte(portproxy.CapabilityUser+":"+capability))
	upgrade := func(cfg *tls.Config, header map[string]string) int {
		t.Helper()
		req, err := http.NewRequest(http.MethodGet, "https://"+m.addr+"/v1alpha/envs/env1/ports/8000/ws", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Connection", "Upgrade")
		req.Header.Set("Upgrade", "websocket")
		for k, v := range header {
			req.Header.Set(k, v)
		}
		client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{TLSClientConfig: cfg, DisableKeepAlives: true}}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	cert := m.tlsWith(t, m.clientCA.ClientBundle(t, trainerID))
	if got := upgrade(cert, map[string]string{"Authorization": basic}); got != http.StatusUnauthorized {
		t.Errorf("certificate and capability = %d, want 401", got)
	}
	for _, v := range []string{"Bearer " + staticToken, ""} {
		got := callAuth(t, m.addr, cert, map[string]string{portproxy.EnvAuthorizationHeader: v})
		for _, r := range authRoutes[2:5] {
			if got[r] != "401" {
				t.Errorf("%s with a certificate and X-Env-Authorization %q = %s, want 401", r, v, got[r])
			}
		}
	}
	if seen := m.daemonSaw(); len(seen) != 0 {
		t.Fatalf("the daemon got %q, want no request", seen)
	}
	if got := upgrade(m.tlsWith(t), map[string]string{"Authorization": basic}); got == http.StatusUnauthorized {
		t.Errorf("capability without a certificate = 401, want it to pass the caller check")
	}
}

// TestCA14PortProxyCertForwardsAuthorization checks CA-14: next to a client
// certificate, an Authorization that is not the static token belongs to the
// daemon and reaches it unchanged, in each form.
func TestCA14PortProxyCertForwardsAuthorization(t *testing.T) {
	if runAsMain() {
		return
	}
	m := startMTLSMain(t, true)
	got := callAuth(t, m.addr, m.tlsWith(t, m.clientCA.ClientBundle(t, trainerID)), map[string]string{"Authorization": "Bearer daemon-token"})
	for _, r := range authRoutes[2:5] {
		if got[r] != "200" {
			t.Errorf("%s = %s, want 200", r, got[r])
		}
	}
	seen := m.daemonSaw()
	if len(seen) != 3 {
		t.Fatalf("the daemon got %d requests, want 3", len(seen))
	}
	for _, v := range seen {
		if v != "Bearer daemon-token" {
			t.Errorf("the daemon got Authorization %q, want %q", v, "Bearer daemon-token")
		}
	}
}

// TestCA32ClientCANeedsPolicy checks CA-32: main with -tls-client-ca-file
// and without -authz-policy-file ends before it listens with an error that
// names both flags. With the policy flag it starts (TestCA5MTLSPrincipal).
func TestCA32ClientCANeedsPolicy(t *testing.T) {
	if runAsMain() {
		return
	}
	dir := t.TempDir()
	ca := testcerts.NewAuthority(t, "CA")
	certFile, keyFile := writePair(t, dir, "serving", ca.Server(t, apiServerName))
	caFile := testcerts.WriteFile(t, dir, "ca.pem", ca.PEM)
	out := exitMain(t, "-listen=127.0.0.1:0", "-tls-cert-file="+certFile, "-tls-key-file="+keyFile, "-tls-client-ca-file="+caFile)
	for _, want := range []string{"-tls-client-ca-file", "-authz-policy-file"} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
}

// TestCA37SpanEnduserID checks CA-37: with tracing, the server span of an
// authenticated gRPC call carries the principal as enduser.id, and a refused
// call carries none.
func TestCA37SpanEnduserID(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(prev) })

	token, err := apiservice.NewBearerAuth(staticToken)
	if err != nil {
		t.Fatal(err)
	}
	collectEnduserIDs := func() []string {
		var got []string
		for _, s := range rec.Ended() {
			if s.SpanKind().String() != "server" {
				continue
			}
			for _, a := range s.Attributes() {
				if a.Key == "enduser.id" {
					got = append(got, a.Value.AsString())
				}
			}
		}
		rec.Reset()
		return got
	}
	checkEnduserID := func(name, want string, got []string) {
		t.Helper()
		switch {
		case want == "" && len(got) != 0:
			t.Errorf("%s: enduser.id = %q, want none", name, got)
		case want != "" && (len(got) != 1 || got[0] != want):
			t.Errorf("%s: enduser.id = %q, want [%q]", name, got, want)
		}
	}

	for name, tc := range map[string]struct {
		auth          *apiservice.Authenticator
		authorization string
		want          string
	}{
		"static token": {apiservice.NewAuthenticator(token, nil, false, nil, nil), "Bearer " + staticToken, apiservice.PrincipalStaticToken},
		"anonymous":    {apiservice.NewAuthenticator(nil, nil, false, nil, nil), "", apiservice.PrincipalAnonymous},
		"refused":      {apiservice.NewAuthenticator(token, nil, false, nil, nil), "Bearer wrong", ""},
	} {
		srv := grpc.NewServer(grpcServerOptions(tc.auth, nil, nil, true)...)
		ateenvv1alpha.RegisterEnvironmentServiceServer(srv, stubEnvironments{})
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		go srv.Serve(lis)
		conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		if tc.authorization != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, "authorization", tc.authorization)
		}
		_, _ = ateenvv1alpha.NewEnvironmentServiceClient(conn).GetEnvironment(ctx, &ateenvv1alpha.GetEnvironmentRequest{Id: "e1"})
		conn.Close()
		srv.Stop()
		checkEnduserID(name, tc.want, collectEnduserIDs())
	}

	// Client certificate cases over TLS: authenticated call stamps
	// mtls:<SPIFFE ID>, and a refused certificate stamps nothing.
	serverCA := testcerts.NewAuthority(t, "server CA")
	clientCA := testcerts.NewAuthority(t, "client CA")
	dir := t.TempDir()
	certFile, keyFile := writePair(t, dir, "serving", serverCA.Server(t, apiServerName))
	caFile := testcerts.WriteFile(t, dir, "client-ca.pem", clientCA.PEM)
	tlsCfg, err := routertls.ServingConfig(certFile, keyFile, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	if err := routertls.VerifyClientCertificates(tlsCfg, caFile, t.Logf); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		bundle []byte
		want   string
	}{
		"client certificate":         {clientCA.ClientBundle(t, trainerID), "mtls:" + trainerID},
		"client certificate refused": {clientCA.ClientBundleURIs(t), ""},
	} {
		srv := grpc.NewServer(append(grpcServerOptions(apiservice.NewAuthenticator(nil, nil, true, nil, nil), nil, nil, true), grpc.Creds(credentials.NewTLS(tlsCfg)))...)
		ateenvv1alpha.RegisterEnvironmentServiceServer(srv, stubEnvironments{})
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		go srv.Serve(lis)
		cfg := clientTLS(serverCA)
		cfg.Certificates = []tls.Certificate{clientCert(t, tc.bundle)}
		conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(credentials.NewTLS(cfg)))
		if err != nil {
			t.Fatal(err)
		}
		_, _ = ateenvv1alpha.NewEnvironmentServiceClient(conn).GetEnvironment(context.Background(), &ateenvv1alpha.GetEnvironmentRequest{Id: "e1"})
		conn.Close()
		srv.Stop()
		checkEnduserID(name, tc.want, collectEnduserIDs())
	}
}
