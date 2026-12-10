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

package env_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"log"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/agent-substrate/env/clients/go"
	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/internaltest/testcerts"
	"github.com/agent-substrate/env/internal/routertls"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/resolver"
)

const customResolverScheme = "ca12test"

type staticResolverBuilder struct{ scheme string }

func (b staticResolverBuilder) Build(target resolver.Target, cc resolver.ClientConn, _ resolver.BuildOptions) (resolver.Resolver, error) {
	_ = cc.UpdateState(resolver.State{Addresses: []resolver.Address{{Addr: target.Endpoint()}}})
	return noopResolver{}, nil
}

func (b staticResolverBuilder) Scheme() string { return b.scheme }

type noopResolver struct{}

func (noopResolver) ResolveNow(resolver.ResolveNowOptions) {}
func (noopResolver) Close()                                {}

func init() {
	resolver.Register(staticResolverBuilder{scheme: customResolverScheme})
}

// apiName is the only name on the test server's certificate. The client
// dials 127.0.0.1, thus only a client that expects apiName passes the name
// check.
const apiName = "ate-env-api.ate-env.svc"

// serveAPI serves the EnvironmentService of ate-env-api on 127.0.0.1, with
// the listener TLS of ate-env-api (routertls.ServingConfig) when cert is
// set, changed by tweak, else in plaintext with h2c. It returns host:port.
func serveAPI(t *testing.T, cert *tls.Certificate, tweak func(*tls.Config)) string {
	t.Helper()
	svc := apiservice.New(nil, "", "")
	svc.Info = apiservice.ServerInfo{Version: "v-tls-test"}
	grpcServer := grpc.NewServer()
	ateenvv1alpha.RegisterEnvironmentServiceServer(grpcServer, svc)
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	srv := &http.Server{Handler: grpcServer, Protocols: &protocols, ErrorLog: log.New(discard{}, "", 0)}
	if cert != nil {
		dir := t.TempDir()
		certPEM, keyPEM := pemPair(t, *cert)
		cfg, err := routertls.ServingConfig(testcerts.WriteFile(t, dir, "tls.crt", certPEM), testcerts.WriteFile(t, dir, "tls.key", keyPEM), t.Logf)
		if err != nil {
			t.Fatal(err)
		}
		if tweak != nil {
			tweak(cfg)
		}
		srv.TLSConfig = cfg
		protocols.SetHTTP2(true)
	} else {
		protocols.SetUnencryptedHTTP2(true)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		if cert != nil {
			_ = srv.ServeTLS(lis, "", "")
		} else {
			_ = srv.Serve(lis)
		}
	}()
	t.Cleanup(func() { srv.Close() })
	return lis.Addr().String()
}

type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }

// pemPair returns the PEM certificate chain and the PEM key of cert.
func pemPair(t *testing.T, cert tls.Certificate) (certPEM, keyPEM []byte) {
	t.Helper()
	for _, der := range cert.Certificate {
		certPEM = append(certPEM, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...)
	}
	keyDER, err := x509.MarshalECPrivateKey(cert.PrivateKey.(*ecdsa.PrivateKey))
	if err != nil {
		t.Fatal(err)
	}
	return certPEM, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}

// serverInfo calls GetServerInfo through a Client with opts.
func serverInfo(t *testing.T, opts env.ClientOptions) (string, error) {
	t.Helper()
	c, err := env.NewClient(opts)
	if err != nil {
		t.Fatalf("NewClient(%q): %v", opts.Endpoint, err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	info, err := c.ServerInfo(ctx)
	return info.GetVersion(), err
}

// TestCA12GoClientHTTPS checks CA-12 for the Go client: an https://
// endpoint dials TLS with the system roots, which do not hold the test CA,
// and an http:// endpoint or a bare host:port dials plaintext.
func TestCA12GoClientHTTPS(t *testing.T) {
	ca := testcerts.NewAuthority(t, "test-ca")
	cert := ca.Server(t, apiName)
	tlsAddr := serveAPI(t, &cert, nil)
	plainAddr := serveAPI(t, nil, nil)

	_, err := serverInfo(t, env.ClientOptions{Endpoint: "https://" + tlsAddr})
	if err == nil || !strings.Contains(err.Error(), "x509") {
		t.Errorf("https:// to the TLS server without its CA = %v, want a certificate verification error", err)
	}
	for _, endpoint := range []string{"http://" + plainAddr, plainAddr, "http://" + plainAddr + "/", plainAddr + "/"} {
		if got, err := serverInfo(t, env.ClientOptions{Endpoint: endpoint}); err != nil || got != "v-tls-test" {
			t.Errorf("%s to the plaintext server = %q, %v; want v-tls-test", endpoint, got, err)
		}
	}
	for _, endpoint := range []string{
		customResolverScheme + ":///" + plainAddr,
		strings.ToUpper(customResolverScheme) + ":///" + plainAddr,
		"DNS:///" + plainAddr,
	} {
		if got, err := serverInfo(t, env.ClientOptions{Endpoint: endpoint}); err != nil || got != "v-tls-test" {
			t.Errorf("%s to the plaintext server = %q, %v; want v-tls-test", endpoint, got, err)
		}
	}
	// A resolver passed only via grpc.WithResolvers is outside the global registry:
	// bare scheme fails NewClient, while http:// and https:// prefixes reach it.
	wr := staticResolverBuilder{scheme: "ca12wr"}
	if _, err := env.NewClient(env.ClientOptions{
		Endpoint:    wr.scheme + ":///" + plainAddr,
		DialOptions: []grpc.DialOption{grpc.WithResolvers(wr)},
	}); err == nil || !strings.Contains(err.Error(), "unsupported scheme") {
		t.Errorf("NewClient(%q with WithResolvers) = %v, want unsupported scheme error", wr.scheme+":///"+plainAddr, err)
	}
	if got, err := serverInfo(t, env.ClientOptions{
		Endpoint:    "http://" + wr.scheme + ":///" + plainAddr,
		DialOptions: []grpc.DialOption{grpc.WithResolvers(wr)},
	}); err != nil || got != "v-tls-test" {
		t.Errorf("http://%s:/// with WithResolvers = %q, %v; want v-tls-test", wr.scheme, got, err)
	}
	if _, err := serverInfo(t, env.ClientOptions{
		Endpoint:    "https://" + wr.scheme + ":///" + tlsAddr,
		DialOptions: []grpc.DialOption{grpc.WithResolvers(wr)},
	}); err == nil || !strings.Contains(err.Error(), "x509") {
		t.Errorf("https://%s:/// with WithResolvers without CA = %v, want x509 error", wr.scheme, err)
	}
	for _, endpoint := range []string{"http://" + tlsAddr, tlsAddr} {
		if _, err := serverInfo(t, env.ClientOptions{Endpoint: endpoint}); err == nil {
			t.Errorf("%s (plaintext) to the TLS server succeeded, want an error", endpoint)
		}
	}
	if _, err := serverInfo(t, env.ClientOptions{Endpoint: "https://" + plainAddr}); err == nil {
		t.Error("https:// to the plaintext server succeeded, want a handshake error")
	}
	if _, err := serverInfo(t, env.ClientOptions{Endpoint: "https://dns:///" + tlsAddr}); err == nil || !strings.Contains(err.Error(), "x509") {
		t.Errorf("https://dns:/// to the TLS server without its CA = %v, want a certificate verification error", err)
	}
	for _, bad := range []string{
		"foo://",
		"HTTPS://" + tlsAddr,
		"HTTP://" + plainAddr,
		"Https://" + tlsAddr,
		"grpcs://" + tlsAddr,
		"tls://" + tlsAddr,
		" https://" + tlsAddr,
		"unknownscheme:///localhost:1",
	} {
		if _, err := env.NewClient(env.ClientOptions{Endpoint: bad}); err == nil || !strings.Contains(err.Error(), "unsupported scheme") {
			t.Errorf("NewClient(%q) = %v, want unsupported scheme error", bad, err)
		}
	}
	for _, empty := range []string{"https://", "http://", "https:///", "http:///", "/"} {
		if _, err := env.NewClient(env.ClientOptions{Endpoint: empty}); err == nil || !strings.Contains(err.Error(), "empty target") {
			t.Errorf("NewClient(%q) = %v, want empty target error", empty, err)
		}
	}
	for _, ok := range []string{
		customResolverScheme + ":///" + plainAddr,
		"dns:///" + plainAddr,
		"passthrough:///bufconn",
		"unix:///tmp/ate-env-test.sock",
		"https://dns:///" + tlsAddr,
	} {
		c, err := env.NewClient(env.ClientOptions{Endpoint: ok})
		if err != nil {
			t.Errorf("NewClient(%q) = %v, want nil", ok, err)
			continue
		}
		_ = c.Close()
	}
}

// TestCA12GoClientTLSConfig checks CA-12 for ClientOptions.TLSConfig: it
// sets the roots, the expected server name and the client certificate. It
// is an error with a plaintext endpoint, which names https://, and with
// GRPCConn. Transport credentials in DialOptions still replace it.
func TestCA12GoClientTLSConfig(t *testing.T) {
	ca := testcerts.NewAuthority(t, "test-ca")
	cert := ca.Server(t, apiName)
	addr := serveAPI(t, &cert, nil)

	trusted := &tls.Config{RootCAs: ca.Pool(), ServerName: apiName}
	if got, err := serverInfo(t, env.ClientOptions{Endpoint: "https://" + addr + "/", TLSConfig: trusted}); err != nil || got != "v-tls-test" {
		t.Fatalf("https:// with the CA and the server name = %q, %v; want v-tls-test", got, err)
	}
	if trusted.MinVersion != 0 || trusted.NextProtos != nil {
		t.Errorf("NewClient changed the caller's TLSConfig: %+v", trusted)
	}
	// Without ServerName the client checks the host of the endpoint.
	if _, err := serverInfo(t, env.ClientOptions{Endpoint: "https://" + addr, TLSConfig: &tls.Config{RootCAs: ca.Pool()}}); err == nil || !strings.Contains(err.Error(), "127.0.0.1") {
		t.Errorf("https:// with the CA and no server name = %v, want a name mismatch for 127.0.0.1", err)
	}
	other := testcerts.NewAuthority(t, "other-ca")
	if _, err := serverInfo(t, env.ClientOptions{Endpoint: "https://" + addr, TLSConfig: &tls.Config{RootCAs: other.Pool(), ServerName: apiName}}); err == nil {
		t.Error("https:// with another CA succeeded, want a verification error")
	}

	// A listener that requires a client certificate signed by ca.
	mtlsAddr := serveAPI(t, &cert, func(c *tls.Config) {
		c.ClientAuth = tls.RequireAndVerifyClientCert
		c.ClientCAs = ca.Pool()
	})
	bundle := ca.ClientBundle(t, "spiffe://cluster.local/ns/rl/sa/trainer")
	clientCert, err := tls.X509KeyPair(bundle, bundle)
	if err != nil {
		t.Fatal(err)
	}
	withCert := &tls.Config{RootCAs: ca.Pool(), ServerName: apiName, Certificates: []tls.Certificate{clientCert}}
	if got, err := serverInfo(t, env.ClientOptions{Endpoint: "https://" + mtlsAddr, TLSConfig: withCert}); err != nil || got != "v-tls-test" {
		t.Errorf("https:// with a client certificate = %q, %v; want v-tls-test", got, err)
	}
	if _, err := serverInfo(t, env.ClientOptions{Endpoint: "https://" + mtlsAddr, TLSConfig: trusted}); err == nil {
		t.Error("https:// without a client certificate to a listener that requires one succeeded, want an error")
	}

	// Transport credentials in DialOptions replace TLSConfig.
	if _, err := serverInfo(t, env.ClientOptions{
		Endpoint:    "https://" + addr,
		TLSConfig:   trusted,
		DialOptions: []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())},
	}); err == nil {
		t.Error("insecure DialOptions to the TLS server succeeded, want them to replace TLSConfig")
	}

	for _, endpoint := range []string{"http://" + addr, addr} {
		_, err := env.NewClient(env.ClientOptions{Endpoint: endpoint, TLSConfig: trusted})
		if err == nil || !strings.Contains(err.Error(), "https://") {
			t.Errorf("TLSConfig with %s = %v, want an error that names https://", endpoint, err)
		}
	}
	if _, err := env.NewClient(env.ClientOptions{Endpoint: "https://", TLSConfig: trusted}); err == nil || !strings.Contains(err.Error(), "empty target") {
		t.Errorf("TLSConfig with https:// = %v, want empty target error", err)
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := env.NewClient(env.ClientOptions{GRPCConn: conn, TLSConfig: trusted}); err == nil || !strings.Contains(err.Error(), "GRPCConn") {
		t.Errorf("TLSConfig with GRPCConn = %v, want an error", err)
	}
}
