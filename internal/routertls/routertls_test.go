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

package routertls_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/internaltest/testcerts"
	"github.com/agent-substrate/env/internal/routertls"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

const routerName = "atenet-router.ate-system.svc"

// echoID answers with the URI SAN of the client certificate, so a test sees
// which identity the client presented.
func echoID(w http.ResponseWriter, r *http.Request) {
	if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 || len(r.TLS.PeerCertificates[0].URIs) == 0 {
		http.Error(w, "no client identity", http.StatusForbidden)
		return
	}
	io.WriteString(w, r.TLS.PeerCertificates[0].URIs[0].String())
}

func newRouter(t *testing.T, ca *testcerts.Authority) *httptest.Server {
	t.Helper()
	srv := httptest.NewUnstartedServer(http.HandlerFunc(echoID))
	srv.TLS = &tls.Config{
		Certificates: []tls.Certificate{ca.Server(t, routerName)},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    ca.Pool(),
	}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

func get(t *testing.T, cfg *tls.Config, url string) (int, string, error) {
	t.Helper()
	tr := &http.Transport{TLSClientConfig: cfg}
	defer tr.CloseIdleConnections()
	resp, err := (&http.Client{Transport: tr}).Get(url)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), nil
}

func TestConfigPresentsTheBundleAndVerifiesTheRouter(t *testing.T) {
	ca := testcerts.NewAuthority(t, "test podcert")
	srv := newRouter(t, ca)
	dir := t.TempDir()
	bundle := testcerts.WriteFile(t, dir, "credential-bundle.pem", ca.ClientBundle(t, routertls.SPIFFEID("ate-env", "ate-env-api")))
	trust := testcerts.WriteFile(t, dir, "trust-bundle.pem", ca.PEM)

	cfg, err := routertls.Options{CredentialBundleFile: bundle, TrustBundleFile: trust, ServerName: routerName}.Config()
	if err != nil {
		t.Fatal(err)
	}
	code, body, err := get(t, cfg, srv.URL)
	if err != nil || code != http.StatusOK || body != "spiffe://cluster.local/ns/ate-env/sa/ate-env-api" {
		t.Fatalf("got %d %q %v", code, body, err)
	}

	// The kubelet rewrites the bundle on rotation; the next handshake
	// presents the new certificate without a restart.
	testcerts.WriteFile(t, dir, "credential-bundle.pem", ca.ClientBundle(t, routertls.SPIFFEID("ate-env", "rotated")))
	code, body, err = get(t, cfg, srv.URL)
	if err != nil || code != http.StatusOK || !strings.HasSuffix(body, "/sa/rotated") {
		t.Fatalf("after rotation: got %d %q %v", code, body, err)
	}
}

func TestConfigRefusesTheWrongRouter(t *testing.T) {
	ca := testcerts.NewAuthority(t, "test podcert")
	srv := newRouter(t, ca)
	dir := t.TempDir()
	bundle := testcerts.WriteFile(t, dir, "credential-bundle.pem", ca.ClientBundle(t, routertls.SPIFFEID("ate-env", "ate-env-api")))
	trust := testcerts.WriteFile(t, dir, "trust-bundle.pem", ca.PEM)

	// A certificate for another name.
	cfg, err := routertls.Options{CredentialBundleFile: bundle, TrustBundleFile: trust, ServerName: "other.ate-system.svc"}.Config()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := get(t, cfg, srv.URL); err == nil || !strings.Contains(err.Error(), "other.ate-system.svc") {
		t.Fatalf("wrong name: err = %v, want a verification error naming the expected name", err)
	}

	// A router signed by a CA the trust bundle does not hold.
	stranger := testcerts.NewAuthority(t, "someone else")
	otherTrust := testcerts.WriteFile(t, dir, "other-trust.pem", stranger.PEM)
	cfg, err = routertls.Options{CredentialBundleFile: bundle, TrustBundleFile: otherTrust, ServerName: routerName}.Config()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := get(t, cfg, srv.URL); err == nil {
		t.Fatal("unknown CA: want a verification error")
	}
}

// A certificate the router's allow-list does not hold is turned away after
// the handshake; the client sees a remote TLS alert, which
// RejectedCertificate recognizes, and Identity names the ID to add.
func TestRejectedCertificate(t *testing.T) {
	ca := testcerts.NewAuthority(t, "test podcert")
	srv := httptest.NewUnstartedServer(http.HandlerFunc(echoID))
	srv.TLS = &tls.Config{
		Certificates:          []tls.Certificate{ca.Server(t, routerName)},
		ClientAuth:            tls.RequireAndVerifyClientCert,
		ClientCAs:             ca.Pool(),
		VerifyPeerCertificate: testcerts.Allow(routertls.SPIFFEID("ate-env", "someone-else")),
	}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	dir := t.TempDir()
	opts := routertls.Options{
		CredentialBundleFile: testcerts.WriteFile(t, dir, "credential-bundle.pem", ca.ClientBundle(t, routertls.SPIFFEID("ate-env", "ate-env-api"))),
		TrustBundleFile:      testcerts.WriteFile(t, dir, "trust-bundle.pem", ca.PEM),
		ServerName:           routerName,
	}
	cfg, err := opts.Config()
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = get(t, cfg, srv.URL)
	if err == nil || !routertls.RejectedCertificate(err) {
		t.Fatalf("not allow-listed: err = %v, want a remote TLS alert that RejectedCertificate recognizes", err)
	}
	if id, err := opts.Identity(); err != nil || id != "spiffe://cluster.local/ns/ate-env/sa/ate-env-api" {
		t.Fatalf("Identity() = %q, %v", id, err)
	}
	for _, other := range []error{nil, errors.New("dial tcp 10.0.0.1:443: connection refused"), errors.New("routertls: verifying the router's certificate for x: expired")} {
		if routertls.RejectedCertificate(other) {
			t.Errorf("RejectedCertificate(%v) = true", other)
		}
	}
}

func TestConfigFailsFastOnBadFiles(t *testing.T) {
	ca := testcerts.NewAuthority(t, "test podcert")
	dir := t.TempDir()
	bundle := testcerts.WriteFile(t, dir, "credential-bundle.pem", ca.ClientBundle(t, routertls.SPIFFEID("ate-env", "ate-env-api")))
	trust := testcerts.WriteFile(t, dir, "trust-bundle.pem", ca.PEM)
	empty := testcerts.WriteFile(t, dir, "empty.pem", nil)
	for _, o := range []routertls.Options{
		{TrustBundleFile: trust, ServerName: routerName},
		{CredentialBundleFile: bundle, ServerName: routerName},
		{CredentialBundleFile: bundle, TrustBundleFile: trust},
		{CredentialBundleFile: dir + "/missing.pem", TrustBundleFile: trust, ServerName: routerName},
		{CredentialBundleFile: bundle, TrustBundleFile: empty, ServerName: routerName},
		{CredentialBundleFile: empty, TrustBundleFile: trust, ServerName: routerName},
	} {
		if _, err := o.Config(); err == nil {
			t.Errorf("%+v: want an error", o)
		}
	}
	if got := routertls.SPIFFEID("ate-env", "ate-env-api"); got != "spiffe://cluster.local/ns/ate-env/sa/ate-env-api" {
		t.Errorf("SPIFFEID = %q", got)
	}
}

type waitPeerCloseCreds struct {
	credentials.TransportCredentials
	peerClosed <-chan struct{}
}

func (w waitPeerCloseCreds) ClientHandshake(ctx context.Context, authority string, rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	conn, info, err := w.TransportCredentials.ClientHandshake(ctx, authority, rawConn)
	if err != nil {
		return nil, nil, err
	}
	if _, ok := conn.(syscall.Conn); !ok {
		conn.Close()
		return nil, nil, errors.New("wrapped connection dropped syscall.Conn")
	}
	select {
	case <-w.peerClosed:
	case <-ctx.Done():
		conn.Close()
		return nil, nil, ctx.Err()
	}
	return conn, info, nil
}

func (w waitPeerCloseCreds) Clone() credentials.TransportCredentials {
	return waitPeerCloseCreds{
		TransportCredentials: w.TransportCredentials.Clone(),
		peerClosed:           w.peerClosed,
	}
}

// In TLS 1.3 the client finishes Handshake before the router verifies the
// client certificate. When the router sends a TLS alert and closes the TCP
// connection before grpc-go writes its HTTP/2 client preface and initial
// SETTINGS frame, TransportCredentials still reports the TLS alert so
// RejectedCertificate matches it.
func TestTransportCredentialsReadsPostHandshakeAlert(t *testing.T) {
	ca := testcerts.NewAuthority(t, "test podcert")
	peerClosed := make(chan struct{})
	var closeOnce sync.Once

	srv := httptest.NewUnstartedServer(http.HandlerFunc(echoID))
	srv.EnableHTTP2 = true
	srv.TLS = &tls.Config{
		Certificates:          []tls.Certificate{ca.Server(t, routerName)},
		ClientAuth:            tls.RequireAndVerifyClientCert,
		ClientCAs:             ca.Pool(),
		VerifyPeerCertificate: testcerts.Allow(routertls.SPIFFEID("ate-env", "someone-else")),
	}
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateClosed {
			closeOnce.Do(func() { close(peerClosed) })
		}
	}
	srv.StartTLS()
	t.Cleanup(srv.Close)

	dir := t.TempDir()
	cfg, err := routertls.Options{
		CredentialBundleFile: testcerts.WriteFile(t, dir, "credential-bundle.pem", ca.ClientBundle(t, routertls.SPIFFEID("ate-env", "ate-env-api"))),
		TrustBundleFile:      testcerts.WriteFile(t, dir, "trust-bundle.pem", ca.PEM),
		ServerName:           routerName,
	}.Config()
	if err != nil {
		t.Fatal(err)
	}

	creds := waitPeerCloseCreds{
		TransportCredentials: routertls.TransportCredentials(cfg),
		peerClosed:           peerClosed,
	}
	conn, err := grpc.NewClient(strings.TrimPrefix(srv.URL, "https://"), grpc.WithTransportCredentials(creds))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = conn.Invoke(ctx, "/ateenv.test.Nothing/Ping", &emptypb.Empty{}, &emptypb.Empty{})
	_ = conn.Close()
	if !routertls.RejectedCertificate(err) {
		t.Fatalf("Invoke() = %v, want a remote TLS alert recognized by RejectedCertificate", err)
	}

	// An allow-listed client certificate completes RPCs normally through
	// TransportCredentials.
	lis, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates:          []tls.Certificate{ca.Server(t, routerName)},
		ClientAuth:            tls.RequireAndVerifyClientCert,
		ClientCAs:             ca.Pool(),
		NextProtos:            []string{"h2"},
		VerifyPeerCertificate: testcerts.Allow(routertls.SPIFFEID("ate-env", "ate-env-api")),
	})
	if err != nil {
		t.Fatal(err)
	}
	gsrv := grpc.NewServer()
	t.Cleanup(gsrv.Stop)
	go gsrv.Serve(lis)

	okConn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(routertls.TransportCredentials(cfg).Clone()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = okConn.Close() })
	if err := okConn.Invoke(ctx, "/ateenv.test.Nothing/Ping", &emptypb.Empty{}, &emptypb.Empty{}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("Invoke() with allow-listed certificate = %v, want Unimplemented", err)
	}
}

const controlName = "api.ate-system.svc"

// newServer is a TLS server that serves cert and asks for no client
// certificate, as ate-api-server does for a caller that sends a token.
func newServer(t *testing.T, cert tls.Certificate) *httptest.Server {
	t.Helper()
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok") }))
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

// TestServerTrustConfigVerifiesTheServer checks AE-14: a server whose
// certificate chains to the bundle and names the server name is reached.
func TestServerTrustConfigVerifiesTheServer(t *testing.T) {
	ca := testcerts.NewAuthority(t, "test servicedns")
	srv := newServer(t, ca.Server(t, controlName))
	trust := testcerts.WriteFile(t, t.TempDir(), "trust-bundle.pem", ca.PEM)
	cfg, err := routertls.ServerTrustConfig(trust, controlName, "the control plane")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.GetClientCertificate != nil || len(cfg.Certificates) != 0 {
		t.Error("the configuration presents a client certificate, want none")
	}
	if code, body, err := get(t, cfg, srv.URL); err != nil || code != http.StatusOK || body != "ok" {
		t.Fatalf("got %d %q %v", code, body, err)
	}
}

// TestServerTrustConfigRefusesTheWrongServer checks AE-14: a certificate
// from another CA, or for another name, fails the handshake.
func TestServerTrustConfigRefusesTheWrongServer(t *testing.T) {
	ca := testcerts.NewAuthority(t, "test servicedns")
	other := testcerts.NewAuthority(t, "another CA")
	trust := testcerts.WriteFile(t, t.TempDir(), "trust-bundle.pem", ca.PEM)
	cfg, err := routertls.ServerTrustConfig(trust, controlName, "the control plane")
	if err != nil {
		t.Fatal(err)
	}
	for name, cert := range map[string]tls.Certificate{
		"another CA":   other.Server(t, controlName),
		"another name": ca.Server(t, "impostor.ate-system.svc"),
	} {
		srv := newServer(t, cert)
		_, _, err := get(t, cfg, srv.URL)
		if err == nil || !strings.Contains(err.Error(), "the control plane") {
			t.Errorf("%s: err = %v, want a verification error that names the control plane", name, err)
		}
	}
}

// TestServerTrustConfigFollowsRotation checks AE-15: after the bundle file
// is rewritten with a new CA, a server certificate from that CA verifies on
// the next handshake, with the same configuration.
func TestServerTrustConfigFollowsRotation(t *testing.T) {
	oldCA := testcerts.NewAuthority(t, "old servicedns")
	newCA := testcerts.NewAuthority(t, "new servicedns")
	dir := t.TempDir()
	trust := testcerts.WriteFile(t, dir, "trust-bundle.pem", oldCA.PEM)
	cfg, err := routertls.ServerTrustConfig(trust, controlName, "the control plane")
	if err != nil {
		t.Fatal(err)
	}
	srv := newServer(t, newCA.Server(t, controlName))
	if _, _, err := get(t, cfg, srv.URL); err == nil {
		t.Fatal("a certificate from a CA outside the bundle verified")
	}
	// The kubelet rewrites the projected file with both CAs during a
	// rotation. The size changes, so the next handshake reads it again.
	testcerts.WriteFile(t, dir, "trust-bundle.pem", append(append([]byte(nil), oldCA.PEM...), newCA.PEM...))
	if code, _, err := get(t, cfg, srv.URL); err != nil || code != http.StatusOK {
		t.Fatalf("after rotation: got %d %v", code, err)
	}
}

// TestServerTrustConfigFollowsSymlinkSwap checks AE-15 for the kubelet's
// layout: the bundle path is a symlink, and a rotation points it at another
// file atomically. The new file has the same size and modification time as
// the old one, so only its identity tells them apart.
func TestServerTrustConfigFollowsSymlinkSwap(t *testing.T) {
	oldCA := testcerts.NewAuthority(t, "old servicedns")
	newCA := testcerts.NewAuthority(t, "new servicedns")
	dir := t.TempDir()
	// Text outside PEM blocks is ignored: pad both files to one size.
	size := max(len(oldCA.PEM), len(newCA.PEM)) + 1
	pad := func(b []byte) []byte {
		return append(append([]byte(nil), b...), bytes.Repeat([]byte("\n"), size-len(b))...)
	}
	stamp := time.Now().Add(-time.Hour).Truncate(time.Second)
	for name, b := range map[string][]byte{"old.pem": pad(oldCA.PEM), "new.pem": pad(newCA.PEM)} {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, b, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(p, stamp, stamp); err != nil {
			t.Fatal(err)
		}
	}
	trust := filepath.Join(dir, "trust-bundle.pem")
	if err := os.Symlink("old.pem", trust); err != nil {
		t.Fatal(err)
	}
	cfg, err := routertls.ServerTrustConfig(trust, controlName, "the control plane")
	if err != nil {
		t.Fatal(err)
	}
	srv := newServer(t, newCA.Server(t, controlName))
	if _, _, err := get(t, cfg, srv.URL); err == nil {
		t.Fatal("a certificate from a CA outside the bundle verified")
	}
	tmp := filepath.Join(dir, "trust-bundle.pem.tmp")
	if err := os.Symlink("new.pem", tmp); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, trust); err != nil {
		t.Fatal(err)
	}
	if code, _, err := get(t, cfg, srv.URL); err != nil || code != http.StatusOK {
		t.Fatalf("after the symlink swap: got %d %v", code, err)
	}
}

// TestServerTrustConfigFailsFastOnBadFiles checks AE-16 for the bundle: a
// missing or empty file, or no server name, fails at once.
func TestServerTrustConfigFailsFastOnBadFiles(t *testing.T) {
	ca := testcerts.NewAuthority(t, "test servicedns")
	dir := t.TempDir()
	trust := testcerts.WriteFile(t, dir, "trust-bundle.pem", ca.PEM)
	empty := testcerts.WriteFile(t, dir, "empty.pem", nil)
	for _, tc := range []struct{ file, name string }{
		{"", controlName},
		{trust, ""},
		{dir + "/missing.pem", controlName},
		{empty, controlName},
	} {
		if _, err := routertls.ServerTrustConfig(tc.file, tc.name, "the control plane"); err == nil {
			t.Errorf("%+v: want an error", tc)
		}
	}
}

// TestServingConfigReloadAndLastGood checks CA-2 on ServingConfig: a change
// of size alone is picked up, a change that does not load or a deleted file
// keeps the last good certificate and is logged once over many handshakes,
// and a later good change is picked up again.
func TestServingConfigReloadAndLastGood(t *testing.T) {
	ca := testcerts.NewAuthority(t, "test CA")
	dir := t.TempDir()
	path := filepath.Join(dir, "bundle.pem")
	stamp := time.Now().Add(-time.Hour).Truncate(time.Second)
	write := func(b []byte) {
		t.Helper()
		if err := os.WriteFile(path, b, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, stamp, stamp); err != nil {
			t.Fatal(err)
		}
	}
	var logs []string
	logf := func(format string, args ...any) { logs = append(logs, format) }

	first := ca.ClientBundle(t, "spiffe://test/first")
	write(first)
	cfg, err := routertls.ServingConfig(path, path, logf)
	if err != nil {
		t.Fatal(err)
	}
	leaf := func() []byte {
		t.Helper()
		cert, err := cfg.GetCertificate(&tls.ClientHelloInfo{})
		if err != nil {
			t.Fatalf("GetCertificate: %v", err)
		}
		return cert.Certificate[0]
	}
	want, err := tls.X509KeyPair(first, first)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(leaf(), want.Certificate[0]) {
		t.Fatal("the first certificate is not the file's")
	}

	// Same inode and modification time, another size.
	second := ca.ClientBundle(t, "spiffe://test/second")
	write(append(append([]byte(nil), second...), bytes.Repeat([]byte("\n"), max(1, len(first)+1-len(second)))...))
	want, _ = tls.X509KeyPair(second, second)
	if !bytes.Equal(leaf(), want.Certificate[0]) {
		t.Fatal("a change of size alone was not picked up")
	}

	for name, change := range map[string]func(){
		"not PEM": func() { write([]byte("not PEM")) },
		"deleted": func() {
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
		},
	} {
		logs = nil
		change()
		for range 3 {
			if !bytes.Equal(leaf(), want.Certificate[0]) {
				t.Errorf("%s: the last good certificate was not kept", name)
			}
		}
		if len(logs) != 1 {
			t.Errorf("%s: %d log lines over 3 handshakes, want 1: %q", name, len(logs), logs)
		}
	}

	third := ca.ClientBundle(t, "spiffe://test/third")
	write(third)
	want, _ = tls.X509KeyPair(third, third)
	if !bytes.Equal(leaf(), want.Certificate[0]) {
		t.Fatal("after failed reloads, a good change was not picked up")
	}
}

// TestServingConfigParsesOnlyAfterChange checks CA-2 on ServingConfig: the
// files are parsed again only after a change. New content with the same
// file, size and modification time is not picked up until the modification
// time changes.
func TestServingConfigParsesOnlyAfterChange(t *testing.T) {
	ca := testcerts.NewAuthority(t, "test CA")
	path := filepath.Join(t.TempDir(), "bundle.pem")
	first := ca.ClientBundle(t, "spiffe://test/first")
	second := ca.ClientBundle(t, "spiffe://test/second")
	size := max(len(first), len(second)) + 1
	stamp := time.Now().Add(-time.Hour).Truncate(time.Second)
	write := func(b []byte, at time.Time) {
		t.Helper()
		padded := append(append([]byte(nil), b...), bytes.Repeat([]byte("\n"), size-len(b))...)
		if err := os.WriteFile(path, padded, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, at, at); err != nil {
			t.Fatal(err)
		}
	}
	write(first, stamp)
	cfg, err := routertls.ServingConfig(path, path, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	leaf := func() []byte {
		t.Helper()
		cert, err := cfg.GetCertificate(&tls.ClientHelloInfo{})
		if err != nil {
			t.Fatalf("GetCertificate: %v", err)
		}
		return cert.Certificate[0]
	}
	wantFirst, _ := tls.X509KeyPair(first, first)
	wantSecond, _ := tls.X509KeyPair(second, second)

	write(second, stamp)
	if !bytes.Equal(leaf(), wantFirst.Certificate[0]) {
		t.Fatal("the files were parsed again with no change of file, size or modification time")
	}
	write(second, stamp.Add(time.Second))
	if !bytes.Equal(leaf(), wantSecond.Certificate[0]) {
		t.Fatal("a change of modification time was not picked up")
	}
}

// selfSigned returns a PEM bundle (key, then certificate) of a self-signed
// certificate valid from notBefore to notAfter.
func selfSigned(t *testing.T, notBefore, notAfter time.Time) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "ate-env-api.test"},
		DNSNames:     []string{"ate-env-api.test"},
		NotBefore:    notBefore,
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return append(pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...)
}

// TestServingConfigWarnsOnInvalidCertificate checks CA-2 on ServingConfig:
// an expired or not yet valid certificate loads, at start and on reload,
// with one log line per load that names the file and its validity. A valid
// certificate gives no log line.
func TestServingConfigWarnsOnInvalidCertificate(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	expired := selfSigned(t, now.Add(-48*time.Hour), now.Add(-24*time.Hour))
	notYet := selfSigned(t, now.Add(24*time.Hour), now.Add(48*time.Hour))
	valid := selfSigned(t, now.Add(-time.Hour), now.Add(24*time.Hour))
	path := filepath.Join(t.TempDir(), "bundle.pem")
	stamp := now.Add(-time.Hour)
	write := func(b []byte) {
		t.Helper()
		stamp = stamp.Add(time.Second)
		if err := os.WriteFile(path, b, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, stamp, stamp); err != nil {
			t.Fatal(err)
		}
	}
	var logs []string
	logf := func(format string, args ...any) { logs = append(logs, fmt.Sprintf(format, args...)) }

	write(expired)
	cfg, err := routertls.ServingConfig(path, path, logf)
	if err != nil {
		t.Fatalf("an expired certificate does not load: %v", err)
	}
	handshakes := func() {
		t.Helper()
		for range 3 {
			if _, err := cfg.GetCertificate(&tls.ClientHelloInfo{}); err != nil {
				t.Fatalf("GetCertificate: %v", err)
			}
		}
	}
	check := func(what string, notAfter time.Time) {
		t.Helper()
		handshakes()
		want := notAfter.UTC().Format(time.RFC3339)
		if len(logs) != 1 || !strings.Contains(logs[0], path) || !strings.Contains(logs[0], want) {
			t.Errorf("%s: logs = %q, want one line naming %s and %s", what, logs, path, want)
		}
		logs = nil
	}
	check("expired at start", now.Add(-24*time.Hour))

	write(valid)
	handshakes()
	if len(logs) != 0 {
		t.Errorf("a valid certificate logged %q", logs)
	}
	write(notYet)
	check("not yet valid on reload", now.Add(48*time.Hour))
	write(expired)
	check("expired on reload", now.Add(-24*time.Hour))
}

// TestServingConfigWarnsWhenServedCertificateExpires checks CA-2: a served
// certificate that expires while the server runs, with no change of the
// files, logs the validity warning once, at the next handshake.
func TestServingConfigWarnsWhenServedCertificateExpires(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	notAfter := now.Add(2 * time.Second)
	path := filepath.Join(t.TempDir(), "bundle.pem")
	if err := os.WriteFile(path, selfSigned(t, now.Add(-time.Hour), notAfter), 0o600); err != nil {
		t.Fatal(err)
	}
	var logs []string
	logf := func(format string, args ...any) { logs = append(logs, fmt.Sprintf(format, args...)) }
	cfg, err := routertls.ServingConfig(path, path, logf)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cfg.GetCertificate(&tls.ClientHelloInfo{}); err != nil {
		t.Fatal(err)
	}
	if len(logs) != 0 {
		t.Fatalf("a valid certificate logged %q", logs)
	}
	time.Sleep(time.Until(notAfter.Add(1100 * time.Millisecond)))
	for range 3 {
		if _, err := cfg.GetCertificate(&tls.ClientHelloInfo{}); err != nil {
			t.Fatalf("GetCertificate: %v", err)
		}
	}
	want := notAfter.UTC().Format(time.RFC3339)
	if len(logs) != 1 || !strings.Contains(logs[0], path) || !strings.Contains(logs[0], want) {
		t.Errorf("logs = %q, want one line naming %s and %s", logs, path, want)
	}
}

// TestVerifyClientCertificatesRejectsPartialBundle checks that a client CA
// bundle with a truncated, corrupt, or non-certificate PEM block fails at
// start and keeps the last good bundle on reload with one log line.
func TestVerifyClientCertificatesRejectsPartialBundle(t *testing.T) {
	ca1 := testcerts.NewAuthority(t, "client CA 1")
	ca2 := testcerts.NewAuthority(t, "client CA 2")
	serverCA := testcerts.NewAuthority(t, "server CA")
	dir := t.TempDir()
	serving := serverCA.ClientBundle(t, "spiffe://cluster.local/ns/ate/sa/api")
	certPath := testcerts.WriteFile(t, dir, "serving.pem", serving)
	caPath := filepath.Join(dir, "client-ca.pem")
	stamp := time.Now().Add(-time.Hour).Truncate(time.Second)
	writeCA := func(b []byte) {
		t.Helper()
		stamp = stamp.Add(time.Second)
		if err := os.WriteFile(caPath, b, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(caPath, stamp, stamp); err != nil {
			t.Fatal(err)
		}
	}

	badDER := []byte("-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n")
	badB64 := []byte("-----BEGIN CERTIFICATE-----\n!!!bad-base64!!!\n-----END CERTIFICATE-----\n")
	keyBlock := ca2.ClientBundle(t, "spiffe://cluster.local/ns/rl/sa/x")
	badCases := map[string][]byte{
		"truncated trailing PEM": append(append([]byte(nil), ca2.PEM...), ca1.PEM[:len(ca1.PEM)/2]...),
		"truncated leading PEM":  append(append([]byte(nil), ca1.PEM[:len(ca1.PEM)/2]...), ca2.PEM...),
		"corrupt base64 before":  append(append([]byte(nil), badB64...), ca2.PEM...),
		"corrupt base64 after":   append(append([]byte(nil), ca2.PEM...), badB64...),
		"invalid DER cert":       append(append([]byte(nil), ca2.PEM...), badDER...),
		"private key block":      keyBlock,
	}

	// At startup, each partially valid or corrupt bundle must fail.
	for name, data := range badCases {
		writeCA(data)
		cfg, err := routertls.ServingConfig(certPath, certPath, t.Logf)
		if err != nil {
			t.Fatal(err)
		}
		if err := routertls.VerifyClientCertificates(cfg, caPath, t.Logf); err == nil {
			t.Errorf("startup %s: want error, got nil", name)
		}
	}

	// After starting with ca1, each bad reload keeps ca1 and logs once.
	writeCA(ca1.PEM)
	var logs []string
	logf := func(format string, args ...any) { logs = append(logs, fmt.Sprintf(format, args...)) }
	cfg, err := routertls.ServingConfig(certPath, certPath, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	if err := routertls.VerifyClientCertificates(cfg, caPath, logf); err != nil {
		t.Fatal(err)
	}
	parseLeaf := func(bundle []byte) *x509.Certificate {
		t.Helper()
		blk, _ := pem.Decode(bundle)
		c, err := x509.ParseCertificate(blk.Bytes)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	leaf1 := parseLeaf(ca1.ClientBundle(t, "spiffe://cluster.local/ns/rl/sa/a"))
	leaf2 := parseLeaf(ca2.ClientBundle(t, "spiffe://cluster.local/ns/rl/sa/a"))

	for name, data := range badCases {
		logs = nil
		writeCA(data)
		if err := cfg.VerifyConnection(tls.ConnectionState{PeerCertificates: []*x509.Certificate{leaf1}}); err != nil {
			t.Errorf("reload %s: ca1 leaf rejected (%v), want last good bundle kept", name, err)
		}
		if err := cfg.VerifyConnection(tls.ConnectionState{PeerCertificates: []*x509.Certificate{leaf2}}); err == nil {
			t.Errorf("reload %s: ca2 leaf accepted, want partial bundle rejected", name)
		}
		if len(logs) != 1 {
			t.Errorf("reload %s: %d log lines, want 1: %q", name, len(logs), logs)
		}
		// Reset lastErr by reloading good ca1 so each case logs fresh.
		writeCA(ca1.PEM)
		if err := cfg.VerifyConnection(tls.ConnectionState{PeerCertificates: []*x509.Certificate{leaf1}}); err != nil {
			t.Fatalf("restore ca1 after %s: %v", name, err)
		}
	}
}
