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
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"flag"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	"github.com/agent-substrate/env/internal/internaltest/fakerouter"
	"github.com/agent-substrate/env/internal/internaltest/testcerts"
	"github.com/agent-substrate/env/internal/portproxy"
	"github.com/agent-substrate/env/internal/routertls"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// apiServerName is the name the test serving certificates carry.
const apiServerName = "ate-env-api.test"

// runAsMain runs main with the flags of GO_ATE_ENV_API_ARGS when the test
// binary is the child that startMain or exitMain started, and reports
// whether it did.
func runAsMain() bool {
	if os.Getenv("GO_WANT_ATE_ENV_API_MAIN") != "1" {
		return false
	}
	flag.CommandLine = flag.NewFlagSet("ate-env-api", flag.ExitOnError)
	os.Args = strings.Split(os.Getenv("GO_ATE_ENV_API_ARGS"), "\n")
	main()
	return true
}

func mainCommand(ctx context.Context, t *testing.T, args []string) *exec.Cmd {
	t.Helper()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+t.Name()+"$")
	cmd.Env = append(os.Environ(),
		"GO_WANT_ATE_ENV_API_MAIN=1",
		"GO_ATE_ENV_API_ARGS="+strings.Join(append([]string{"ate-env-api"}, args...), "\n"),
	)
	return cmd
}

// mainProcess is main running in a child process.
type mainProcess struct {
	addr string
	cmd  *exec.Cmd
	// exited is closed once the child has exited and all its output is read.
	exited <-chan struct{}
	mu     sync.Mutex
	out    bytes.Buffer
}

// logs returns what the child has logged so far.
func (p *mainProcess) logs() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.out.String()
}

var listeningRE = regexp.MustCompile(`listening on (\S+) \(TLS`)

// startMain starts main with args in a child process and waits until it
// logs the address it listens on. The child is killed when the test ends.
func startMain(t *testing.T, args ...string) *mainProcess {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	cmd := mainCommand(ctx, t, args)
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stdout = cmd.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	listening := make(chan string, 1)
	done := make(chan struct{})
	p := &mainProcess{cmd: cmd, exited: done}
	go func() {
		defer close(done)
		sc := bufio.NewScanner(stderr)
		for sc.Scan() {
			p.mu.Lock()
			p.out.WriteString(sc.Text() + "\n")
			p.mu.Unlock()
			if m := listeningRE.FindStringSubmatch(sc.Text()); m != nil {
				listening <- m[1]
			}
		}
	}()
	t.Cleanup(func() {
		cancel()
		<-done
		_ = cmd.Wait()
	})
	select {
	case p.addr = <-listening:
	case <-done:
		t.Fatalf("main exited before it listened; output:\n%s", p.logs())
	case <-time.After(10 * time.Second):
		t.Fatalf("main did not listen in 10s; output:\n%s", p.logs())
	}
	return p
}

// exitMain runs main with args in a child process against a control plane
// address that counts connections, and returns its output once it exits.
// It fails the test when main keeps running or connects to the control
// plane first.
func exitMain(t *testing.T, args ...string) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	var accepted atomic.Int32
	go func() {
		for {
			conn, err := lis.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			_ = conn.Close()
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := mainCommand(ctx, t, append([]string{"-ateapi=" + lis.Addr().String()}, args...))
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("main kept running with %q; output:\n%s", args, out)
	}
	if err == nil {
		t.Fatalf("main exited 0 with %q; output:\n%s", args, out)
	}
	if strings.Contains(string(out), "listening on") {
		t.Fatalf("main listened with %q; output:\n%s", args, out)
	}
	if n := accepted.Load(); n != 0 {
		t.Fatalf("the control plane accepted %d connection(s) with %q, want 0; output:\n%s", n, args, out)
	}
	return string(out)
}

// startControl serves a fake control plane, whose self-signed certificate
// the default -skip-verify accepts, and returns its address.
func startControl(t *testing.T) string {
	t.Helper()
	addr, stop, err := fakecontrol.New().Serve()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stop)
	return addr
}

// pemPair returns the PEM certificate chain and the PEM private key of cert.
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

// writePair writes cert to dir as name.crt and name.key and returns the paths.
func writePair(t *testing.T, dir, name string, cert tls.Certificate) (certFile, keyFile string) {
	t.Helper()
	c, k := pemPair(t, cert)
	return testcerts.WriteFile(t, dir, name+".crt", c), testcerts.WriteFile(t, dir, name+".key", k)
}

// clientTLS trusts ca for apiServerName.
func clientTLS(ca *testcerts.Authority) *tls.Config {
	return &tls.Config{RootCAs: ca.Pool(), ServerName: apiServerName}
}

// presented returns the leaf certificate the listener at addr presents.
func presented(t *testing.T, addr string, ca *testcerts.Authority) []byte {
	t.Helper()
	conn, err := tls.Dial("tcp", addr, clientTLS(ca))
	if err != nil {
		t.Fatalf("TLS handshake with %s: %v", addr, err)
	}
	defer conn.Close()
	return conn.ConnectionState().PeerCertificates[0].Raw
}

// routeResult is what one route answered.
type routeResult struct {
	status int
	body   string
}

// callRoutes calls gRPC, /healthz, MCP and the three port-proxy forms on
// the listener at addr, over TLS when tlsCfg is set, else in plaintext
// (h2c for gRPC), and returns each answer by route name.
func callRoutes(t *testing.T, addr string, tlsCfg *tls.Config) map[string]routeResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	out := map[string]routeResult{}

	creds := insecure.NewCredentials()
	if tlsCfg != nil {
		creds = credentials.NewTLS(tlsCfg)
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	info, err := ateenvv1alpha.NewEnvironmentServiceClient(conn).GetServerInfo(ctx, &ateenvv1alpha.GetServerInfoRequest{})
	if err != nil {
		t.Fatalf("gRPC GetServerInfo: %v", err)
	}
	out["grpc"] = routeResult{status: http.StatusOK, body: info.GetVersion()}

	scheme := "http"
	client := &http.Client{Timeout: 10 * time.Second}
	if tlsCfg != nil {
		scheme = "https"
		client.Transport = &http.Transport{TLSClientConfig: tlsCfg}
	}
	do := func(name, method, path, host, body string, header map[string]string) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, scheme+"://"+addr+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if host != "" {
			req.Host = host
		}
		for k, v := range header {
			req.Header.Set(k, v)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		if tlsCfg != nil && (resp.TLS == nil || resp.TLS.Version < tls.VersionTLS12) {
			t.Fatalf("%s: answered without TLS 1.2 or later: %+v", name, resp.TLS)
		}
		out[name] = routeResult{status: resp.StatusCode, body: string(b)}
	}
	do("healthz", http.MethodGet, "/healthz", "", "", nil)
	do("mcp", http.MethodPost, "/v1alpha/envs/env1/mcp", "", `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}`,
		map[string]string{"Content-Type": "application/json", "Accept": "application/json, text/event-stream"})
	do("port proxy header form", http.MethodGet, "/hello", "", "", map[string]string{portproxy.EnvIDHeader: "env1", portproxy.EnvPortHeader: "8000"})
	do("port proxy path form", http.MethodGet, "/v1alpha/envs/env1/ports/8000/hello", "", "", nil)
	do("port proxy hostname form", http.MethodGet, "/hello", "8000-env1.ports.test", "", nil)
	return out
}

// TestCA1TLSListenerServesAllRoutes checks CA-1 through main: with
// -tls-cert-file and -tls-key-file, gRPC (ALPN h2), /healthz and MCP
// (http/1.1), and the header, path and hostname forms of the port proxy
// answer over TLS 1.2 or later as the same server answers them in
// plaintext.
func TestCA1TLSListenerServesAllRoutes(t *testing.T) {
	if runAsMain() {
		return
	}
	ca := testcerts.NewAuthority(t, "test CA")
	certFile, keyFile := writePair(t, t.TempDir(), "serving", ca.Server(t, apiServerName))
	control := startControl(t)
	router := fakerouter.New()
	router.RegisterPort("env1", 8000, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "daemon "+r.URL.Path)
	}))
	routerAddr, stopRouter := router.Serve()
	t.Cleanup(stopRouter)
	common := []string{
		"-listen=127.0.0.1:0",
		"-ateapi=" + control,
		"-atenet=" + routerAddr,
		"-atenet-connect=" + routerAddr,
		"-port-proxy-host-suffix=ports.test",
	}

	plain := callRoutes(t, startMain(t, common...).addr, nil)
	tlsMain := startMain(t, append(common, "-tls-cert-file="+certFile, "-tls-key-file="+keyFile)...)
	got := callRoutes(t, tlsMain.addr, clientTLS(ca))

	for name, want := range plain {
		if got[name] != want {
			t.Errorf("%s over TLS = %+v, want %+v as in plaintext", name, got[name], want)
		}
	}
	for _, name := range []string{"port proxy header form", "port proxy path form", "port proxy hostname form"} {
		if got[name].status != http.StatusOK || !strings.HasPrefix(got[name].body, "daemon /hello") {
			t.Errorf("%s over TLS = %+v, want 200 from the daemon", name, got[name])
		}
	}
	if got["healthz"] != (routeResult{http.StatusOK, "ok\n"}) {
		t.Errorf("/healthz over TLS = %+v, want 200 ok", got["healthz"])
	}
	if got["mcp"].status != http.StatusOK {
		t.Errorf("MCP initialize over TLS = %+v, want 200", got["mcp"])
	}

	// The listener offers h2 and http/1.1 and nothing else.
	for _, proto := range []string{"h2", "http/1.1", "spdy/3"} {
		cfg := clientTLS(ca)
		cfg.NextProtos = []string{proto}
		conn, err := tls.Dial("tcp", tlsMain.addr, cfg)
		if proto == "spdy/3" {
			if err == nil || !strings.Contains(err.Error(), "no application protocol") {
				t.Errorf("ALPN %s alone: err = %v, want the server's no_application_protocol alert", proto, err)
			}
			if conn != nil {
				conn.Close()
			}
			continue
		}
		if err != nil {
			t.Fatalf("ALPN %s: %v", proto, err)
		}
		if got := conn.ConnectionState().NegotiatedProtocol; got != proto {
			t.Errorf("ALPN %s: negotiated %q", proto, got)
		}
		conn.Close()
	}
	cfg := clientTLS(ca)
	cfg.MinVersion, cfg.MaxVersion = tls.VersionTLS10, tls.VersionTLS11
	conn, err := tls.Dial("tcp", tlsMain.addr, cfg)
	if err == nil {
		conn.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "protocol version") {
		t.Errorf("a TLS 1.1 handshake: err = %v, want the server's protocol_version alert", err)
	}
}

// TestCA1TLSListenerRefusesPlaintext checks CA-1: a plaintext HTTP request
// and a plaintext gRPC call (h2c) to the TLS listener fail.
func TestCA1TLSListenerRefusesPlaintext(t *testing.T) {
	if runAsMain() {
		return
	}
	ca := testcerts.NewAuthority(t, "test CA")
	certFile, keyFile := writePair(t, t.TempDir(), "serving", ca.Server(t, apiServerName))
	p := startMain(t, "-listen=127.0.0.1:0", "-ateapi="+startControl(t), "-tls-cert-file="+certFile, "-tls-key-file="+keyFile)

	resp, err := (&http.Client{Timeout: 5 * time.Second}).Get("http://" + p.addr + "/healthz")
	if err == nil {
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			t.Errorf("plaintext GET /healthz = 200 %q, want a failure", b)
		}
	}

	conn, err := grpc.NewClient(p.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := ateenvv1alpha.NewEnvironmentServiceClient(conn).GetServerInfo(ctx, &ateenvv1alpha.GetServerInfoRequest{}); err == nil {
		t.Errorf("plaintext gRPC GetServerInfo succeeded on the TLS listener")
	}
}

// TestCA1TLSListenerRequestsNoClientCert checks CA-1 through main: the TLS
// listener does not request a client certificate, in TLS 1.2 or 1.3. The
// mTLS authenticator (CA-5) changes this with -tls-client-ca-file.
func TestCA1TLSListenerRequestsNoClientCert(t *testing.T) {
	if runAsMain() {
		return
	}
	ca := testcerts.NewAuthority(t, "test CA")
	certFile, keyFile := writePair(t, t.TempDir(), "serving", ca.Server(t, apiServerName))
	p := startMain(t, "-listen=127.0.0.1:0", "-ateapi="+startControl(t), "-tls-cert-file="+certFile, "-tls-key-file="+keyFile)
	for _, version := range []uint16{tls.VersionTLS12, tls.VersionTLS13} {
		var requested atomic.Bool
		cfg := clientTLS(ca)
		cfg.MinVersion, cfg.MaxVersion = version, version
		cfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			requested.Store(true)
			return &tls.Certificate{}, nil
		}
		conn, err := tls.Dial("tcp", p.addr, cfg)
		if err != nil {
			t.Fatalf("%s handshake: %v", tls.VersionName(version), err)
		}
		conn.Close()
		if requested.Load() {
			t.Errorf("%s: the listener requested a client certificate", tls.VersionName(version))
		}
	}
}

// TestCA1HandshakeTimeLimit checks CA-1: the -listen server limits the TLS
// handshake and the headers of an HTTP/1.1 request to
// listenReadHeaderTimeout (10 s) and sets no ReadTimeout, WriteTimeout or
// IdleTimeout. With a
// short limit, a client that connects and sends nothing is disconnected,
// and a request body that streams for longer than the limit completes over
// h2 and HTTP/1.1.
func TestCA1HandshakeTimeLimit(t *testing.T) {
	ca := testcerts.NewAuthority(t, "test CA")
	certFile, keyFile := writePair(t, t.TempDir(), "serving", ca.Server(t, apiServerName))
	tlsCfg, err := routertls.ServingConfig(certFile, keyFile, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	if listenReadHeaderTimeout != 10*time.Second {
		t.Fatalf("listenReadHeaderTimeout = %v, want 10s as CA-1 states", listenReadHeaderTimeout)
	}
	for name, cfg := range map[string]*tls.Config{"TLS": tlsCfg, "plaintext": nil} {
		srv := newHTTPServer("127.0.0.1:0", http.NotFoundHandler(), 0, cfg)
		if srv.ReadHeaderTimeout != listenReadHeaderTimeout || srv.ReadTimeout != 0 || srv.WriteTimeout != 0 || srv.IdleTimeout != 0 {
			t.Errorf("%s: ReadHeaderTimeout %v, ReadTimeout %v, WriteTimeout %v, IdleTimeout %v; want %v, 0, 0, 0",
				name, srv.ReadHeaderTimeout, srv.ReadTimeout, srv.WriteTimeout, srv.IdleTimeout, listenReadHeaderTimeout)
		}
	}

	const limit = 200 * time.Millisecond
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := newHTTPServer(lis.Addr().String(), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		io.WriteString(w, string(b))
	}), 0, tlsCfg)
	srv.ReadHeaderTimeout = limit
	go func() { _ = srv.ServeTLS(lis, "", "") }()
	t.Cleanup(func() { _ = srv.Close() })

	conn, err := net.Dial("tcp", lis.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	start := time.Now()
	_ = conn.SetReadDeadline(start.Add(5 * time.Second))
	if _, err := conn.Read(make([]byte, 1)); err == nil {
		t.Error("a silent client got data")
	} else if ne := net.Error(nil); errors.As(err, &ne) && ne.Timeout() {
		t.Errorf("a silent client stayed connected for 5s with a %v limit", limit)
	}

	for proto, major := range map[string]int{"h2": 2, "http/1.1": 1} {
		var protocols http.Protocols
		if major == 2 {
			protocols.SetHTTP2(true)
		} else {
			protocols.SetHTTP1(true)
		}
		client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{TLSClientConfig: clientTLS(ca), Protocols: &protocols}}
		pr, pw := io.Pipe()
		go func() {
			for range 5 {
				time.Sleep(limit)
				if _, err := pw.Write([]byte("x")); err != nil {
					return
				}
			}
			pw.Close()
		}()
		resp, err := client.Post("https://"+lis.Addr().String()+"/", "application/octet-stream", pr)
		if err != nil {
			t.Fatalf("%s: a body that streams for %v: %v", proto, 5*limit, err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || string(b) != "xxxxx" || resp.ProtoMajor != major {
			t.Errorf("%s: %d %q over %s, want 200 \"xxxxx\"", proto, resp.StatusCode, b, resp.Proto)
		}
	}
}

// TestCA1TLSCredentialBundle checks CA-1: one file that holds the chain and
// the key serves as both -tls-cert-file and -tls-key-file, as the podcert
// credential bundle does.
func TestCA1TLSCredentialBundle(t *testing.T) {
	if runAsMain() {
		return
	}
	ca := testcerts.NewAuthority(t, "test CA")
	c, k := pemPair(t, ca.Server(t, apiServerName))
	bundle := testcerts.WriteFile(t, t.TempDir(), "bundle.pem", append(k, c...))
	p := startMain(t, "-listen=127.0.0.1:0", "-ateapi="+startControl(t), "-tls-cert-file="+bundle, "-tls-key-file="+bundle)
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: clientTLS(ca)}}
	resp, err := client.Get("https://" + p.addr + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz over TLS with a credential bundle: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("GET /healthz = %d, want 200", resp.StatusCode)
	}
}

// TestCA1TLSFlagErrors checks CA-1: one of the two flags alone, or files
// that are missing, do not parse or do not match, end main before it
// listens and before it calls the control plane.
func TestCA1TLSFlagErrors(t *testing.T) {
	if runAsMain() {
		return
	}
	ca := testcerts.NewAuthority(t, "test CA")
	dir := t.TempDir()
	certFile, keyFile := writePair(t, dir, "serving", ca.Server(t, apiServerName))
	_, otherKey := writePair(t, dir, "other", ca.Server(t, apiServerName))
	garbage := testcerts.WriteFile(t, dir, "garbage.pem", []byte("not PEM"))
	missing := filepath.Join(dir, "missing.pem")

	for name, tc := range map[string]struct {
		flags []string
		want  string
	}{
		"cert alone":     {[]string{"-tls-cert-file=" + certFile}, "-tls-cert-file and -tls-key-file must be set together"},
		"key alone":      {[]string{"-tls-key-file=" + keyFile}, "-tls-cert-file and -tls-key-file must be set together"},
		"missing cert":   {[]string{"-tls-cert-file=" + missing, "-tls-key-file=" + keyFile}, "no such file"},
		"missing key":    {[]string{"-tls-cert-file=" + certFile, "-tls-key-file=" + missing}, "no such file"},
		"cert not PEM":   {[]string{"-tls-cert-file=" + garbage, "-tls-key-file=" + keyFile}, "-tls-cert-file and -tls-key-file: "},
		"key not PEM":    {[]string{"-tls-cert-file=" + certFile, "-tls-key-file=" + garbage}, "-tls-cert-file and -tls-key-file: "},
		"pair not match": {[]string{"-tls-cert-file=" + certFile, "-tls-key-file=" + otherKey}, "does not match"},
	} {
		t.Run(name, func(t *testing.T) {
			if out := exitMain(t, append([]string{"-listen=127.0.0.1:0"}, tc.flags...)...); !strings.Contains(out, tc.want) {
				t.Errorf("output lacks %q:\n%s", tc.want, out)
			}
		})
	}
}

// replaceFile writes data to a new file and renames it over path, as a
// Secret or podcert projection update swaps the file.
func replaceFile(t *testing.T, path string, data []byte) {
	t.Helper()
	tmp := path + ".new"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}

// rewriteFile writes data into path in place and moves its modification
// time forward, so the change shows even on a coarse clock.
func rewriteFile(t *testing.T, path string, data []byte, at time.Time) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, at, at); err != nil {
		t.Fatal(err)
	}
}

// TestCA2TLSReloadOnChange checks CA-2 through main: after the cert and key
// files change, by a new file in their place or by a write in place, the
// next handshake presents the new certificate with no restart.
func TestCA2TLSReloadOnChange(t *testing.T) {
	if runAsMain() {
		return
	}
	ca := testcerts.NewAuthority(t, "test CA")
	dir := t.TempDir()
	first := ca.Server(t, apiServerName)
	certFile, keyFile := writePair(t, dir, "serving", first)
	p := startMain(t, "-listen=127.0.0.1:0", "-ateapi="+startControl(t), "-tls-cert-file="+certFile, "-tls-key-file="+keyFile)
	if got := presented(t, p.addr, ca); !bytes.Equal(got, first.Certificate[0]) {
		t.Fatal("the first handshake did not present the certificate of the files")
	}

	// A new file in place of each, the key first and then the cert.
	second := ca.Server(t, apiServerName)
	c, k := pemPair(t, second)
	replaceFile(t, keyFile, k)
	replaceFile(t, certFile, c)
	if got := presented(t, p.addr, ca); !bytes.Equal(got, second.Certificate[0]) {
		t.Error("after the files were replaced, the handshake did not present the new certificate")
	}

	// The cert first, with a handshake before the key follows: the change
	// of the key file alone completes the rotation.
	next := ca.Server(t, apiServerName)
	c, k = pemPair(t, next)
	replaceFile(t, certFile, c)
	if got := presented(t, p.addr, ca); !bytes.Equal(got, second.Certificate[0]) {
		t.Error("with a new cert and the old key, the handshake did not present the last good certificate")
	}
	replaceFile(t, keyFile, k)
	if got := presented(t, p.addr, ca); !bytes.Equal(got, next.Certificate[0]) {
		t.Error("after the key file followed the cert, the handshake did not present the new certificate")
	}

	// A write in place, with a new modification time.
	third := ca.Server(t, apiServerName)
	c, k = pemPair(t, third)
	at := time.Now().Add(time.Hour)
	rewriteFile(t, certFile, c, at)
	rewriteFile(t, keyFile, k, at)
	if got := presented(t, p.addr, ca); !bytes.Equal(got, third.Certificate[0]) {
		t.Error("after the files were rewritten in place, the handshake did not present the new certificate")
	}
}

// TestCA2TLSReloadKeepsLastGood checks CA-2 through main: a change to a
// file that does not parse, or to a key that does not match the
// certificate, keeps the last good certificate for later handshakes and
// logs why. A later good change is still picked up.
func TestCA2TLSReloadKeepsLastGood(t *testing.T) {
	if runAsMain() {
		return
	}
	ca := testcerts.NewAuthority(t, "test CA")
	dir := t.TempDir()
	good := ca.Server(t, apiServerName)
	certFile, keyFile := writePair(t, dir, "serving", good)
	p := startMain(t, "-listen=127.0.0.1:0", "-ateapi="+startControl(t), "-tls-cert-file="+certFile, "-tls-key-file="+keyFile)
	goodCert, goodKey := pemPair(t, good)

	_, otherKey := pemPair(t, ca.Server(t, apiServerName))
	for name, change := range map[string]func(){
		"cert not PEM":       func() { replaceFile(t, certFile, []byte("not PEM")) },
		"key does not match": func() { replaceFile(t, keyFile, otherKey) },
	} {
		change()
		for range 2 {
			if got := presented(t, p.addr, ca); !bytes.Equal(got, good.Certificate[0]) {
				t.Errorf("%s: the handshake did not present the last good certificate", name)
			}
		}
		replaceFile(t, certFile, goodCert)
		replaceFile(t, keyFile, goodKey)
	}
	if !strings.Contains(p.logs(), "keeping the last good certificate") {
		t.Errorf("the failed reloads were not logged; output:\n%s", p.logs())
	}

	next := ca.Server(t, apiServerName)
	c, k := pemPair(t, next)
	replaceFile(t, keyFile, k)
	replaceFile(t, certFile, c)
	if got := presented(t, p.addr, ca); !bytes.Equal(got, next.Certificate[0]) {
		t.Error("after a failed reload, a good change was not picked up")
	}
}

// TestCA3PlaintextAndTLSConflict checks the flag conflict of CA-3:
// -insecure-plaintext with -tls-cert-file ends main before it listens.
func TestCA3PlaintextAndTLSConflict(t *testing.T) {
	if runAsMain() {
		return
	}
	ca := testcerts.NewAuthority(t, "test CA")
	certFile, keyFile := writePair(t, t.TempDir(), "serving", ca.Server(t, apiServerName))
	const want = "-insecure-plaintext cannot be set with -tls-cert-file"
	if out := exitMain(t, "-listen=0.0.0.0:0", "-insecure-plaintext", "-tls-cert-file="+certFile, "-tls-key-file="+keyFile); !strings.Contains(out, want) {
		t.Errorf("output lacks %q:\n%s", want, out)
	}
}

// TestCA4NoAuthAndAuthenticatorConflict checks the flag conflict of CA-4:
// -insecure-no-auth with -auth-token-file, -tls-client-ca-file or
// -oidc-config-file ends main before it listens.
func TestCA4NoAuthAndAuthenticatorConflict(t *testing.T) {
	if runAsMain() {
		return
	}
	dir := t.TempDir()
	token := testcerts.WriteFile(t, dir, "token", []byte("secret\n"))
	const want = "-insecure-no-auth cannot be set with -auth-token-file"
	if out := exitMain(t, "-listen=0.0.0.0:0", "-insecure-no-auth", "-auth-token-file="+token); !strings.Contains(out, want) {
		t.Errorf("output lacks %q:\n%s", want, out)
	}
	ca := testcerts.NewAuthority(t, "test CA")
	certFile, keyFile := writePair(t, dir, "serving", ca.Server(t, apiServerName))
	caFile := testcerts.WriteFile(t, dir, "ca.pem", ca.PEM)
	const wantCA = "-insecure-no-auth cannot be set with -tls-client-ca-file"
	if out := exitMain(t, "-listen=0.0.0.0:0", "-insecure-no-auth", "-tls-cert-file="+certFile, "-tls-key-file="+keyFile, "-tls-client-ca-file="+caFile); !strings.Contains(out, wantCA) {
		t.Errorf("output lacks %q:\n%s", wantCA, out)
	}
	const wantOIDC = "-insecure-no-auth cannot be set with -oidc-config-file"
	if out := exitMain(t, "-listen=0.0.0.0:0", "-insecure-no-auth", "-oidc-config-file="+testcerts.WriteFile(t, dir, "oidc.yaml", nil)); !strings.Contains(out, wantOIDC) {
		t.Errorf("output lacks %q:\n%s", wantOIDC, out)
	}
}

// The refusals of CA-3 and CA-4 that main logs before it exits.
const (
	plaintextRefusal = "is not a loopback address and -tls-cert-file is not set"
	noAuthRefusal    = "is not a loopback address and no authenticator is set"
)

// loopbackTo returns addr, the address main logged, with the host replaced
// by 127.0.0.1, so a test dials a listener on 0.0.0.0 or [::] over loopback.
func loopbackTo(t *testing.T, addr string) string {
	t.Helper()
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	return net.JoinHostPort("127.0.0.1", port)
}

// TestCA3PlaintextNeedsOptIn checks CA-3 through main: without
// -tls-cert-file and -insecure-plaintext, a -listen address that is not
// loopback ends main before it listens or calls the control plane, with an
// error that names -tls-cert-file and -insecure-plaintext. An authenticator
// (-auth-token-file or -auth-tokens-file) does not lift the refusal, and it
// keeps the no-auth refusal of CA-4 away. The default -listen (0.0.0.0:7777) without
// flags gets both refusals.
func TestCA3PlaintextNeedsOptIn(t *testing.T) {
	if runAsMain() {
		return
	}
	token := testcerts.WriteFile(t, t.TempDir(), "token", []byte("secret\n"))
	const wantFlags = "Set -tls-cert-file and -tls-key-file, or -insecure-plaintext to serve plaintext on purpose"
	for _, listen := range []string{"0.0.0.0:0", ":0", "[::]:0"} {
		out := exitMain(t, "-listen="+listen, "-auth-token-file="+token)
		if !strings.Contains(out, plaintextRefusal) || !strings.Contains(out, wantFlags) {
			t.Errorf("-listen=%s: output lacks %q and %q:\n%s", listen, plaintextRefusal, wantFlags, out)
		}
		if strings.Contains(out, noAuthRefusal) {
			t.Errorf("-listen=%s with -auth-token-file: output has %q:\n%s", listen, noAuthRefusal, out)
		}
	}
	// -auth-tokens-file is an authenticator too (CA-47).
	tokens := testcerts.WriteFile(t, t.TempDir(), "tokens", []byte("trainer: abcdefghijklmnopqrstuvwxyz\n"))
	if out := exitMain(t, "-listen=0.0.0.0:0", "-auth-tokens-file="+tokens); !strings.Contains(out, plaintextRefusal) || strings.Contains(out, noAuthRefusal) {
		t.Errorf("-auth-tokens-file alone: output lacks %q or has %q:\n%s", plaintextRefusal, noAuthRefusal, out)
	}
	out := exitMain(t)
	for _, want := range []string{"-listen 0.0.0.0:7777 " + plaintextRefusal, "-listen 0.0.0.0:7777 " + noAuthRefusal} {
		if !strings.Contains(out, want) {
			t.Errorf("default flags: output lacks %q:\n%s", want, out)
		}
	}
}

// TestCA3InsecurePlaintextServesH2C checks CA-3 through main: with
// -insecure-plaintext, a -listen address that is not loopback serves gRPC
// over h2c, and /healthz, MCP and the three port-proxy forms over HTTP/1.1,
// as a loopback listener does.
func TestCA3InsecurePlaintextServesH2C(t *testing.T) {
	if runAsMain() {
		return
	}
	router := fakerouter.New()
	router.RegisterPort("env1", 8000, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "daemon "+r.URL.Path)
	}))
	routerAddr, stopRouter := router.Serve()
	t.Cleanup(stopRouter)
	common := []string{
		"-ateapi=" + startControl(t),
		"-atenet=" + routerAddr,
		"-atenet-connect=" + routerAddr,
		"-port-proxy-host-suffix=ports.test",
		"-insecure-no-auth",
	}
	want := callRoutes(t, startMain(t, append(common, "-listen=127.0.0.1:0")...).addr, nil)
	p := startMain(t, append(common, "-listen=0.0.0.0:0", "-insecure-plaintext")...)
	got := callRoutes(t, loopbackTo(t, p.addr), nil)
	for name, w := range want {
		if got[name] != w {
			t.Errorf("%s with -insecure-plaintext = %+v, want %+v as on loopback", name, got[name], w)
		}
	}
	for _, name := range []string{"port proxy header form", "port proxy path form", "port proxy hostname form"} {
		if got[name].status != http.StatusOK || !strings.HasPrefix(got[name].body, "daemon /hello") {
			t.Errorf("%s with -insecure-plaintext = %+v, want 200 from the daemon", name, got[name])
		}
	}
	if got["healthz"] != (routeResult{http.StatusOK, "ok\n"}) || got["mcp"].status != http.StatusOK {
		t.Errorf("/healthz = %+v and MCP = %+v with -insecure-plaintext, want 200 each", got["healthz"], got["mcp"])
	}
}

// TestCA3LoopbackPlaintext checks CA-3 and the loopback half of CA-4
// through main: a loopback -listen address (127.0.0.1 or localhost) serves
// gRPC over h2c and /healthz in plaintext, to a caller without a
// credential, with neither -insecure-plaintext nor -insecure-no-auth. It
// calls no port-proxy route, so main dials no router.
func TestCA3LoopbackPlaintext(t *testing.T) {
	if runAsMain() {
		return
	}
	control := startControl(t)
	for _, listen := range []string{"127.0.0.1:0", "localhost:0"} {
		t.Run(listen, func(t *testing.T) {
			p := startMain(t, "-listen="+listen, "-ateapi="+control)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			conn, err := grpc.NewClient(p.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			if _, err := ateenvv1alpha.NewEnvironmentServiceClient(conn).GetServerInfo(ctx, &ateenvv1alpha.GetServerInfoRequest{}); err != nil {
				t.Errorf("h2c GetServerInfo on %s without a credential: %v", listen, err)
			}
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+p.addr+"/healthz", nil)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("plaintext GET /healthz on %s: %v", listen, err)
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK || string(body) != "ok\n" {
				t.Errorf("plaintext /healthz on %s = %d %q, want 200 ok", listen, resp.StatusCode, body)
			}
			if logs := p.logs(); strings.Contains(logs, plaintextRefusal) || strings.Contains(logs, noAuthRefusal) {
				t.Errorf("main logged a refusal on loopback; output:\n%s", logs)
			}
		})
	}
}

// TestCA4AuthRequired checks CA-4 through main: without -auth-token-file,
// -auth-tokens-file, -tls-client-ca-file, -oidc-config-file and
// -insecure-no-auth, a -listen address that is not loopback ends main before
// it listens or calls the control plane, with an error that names the five
// flags. TLS does not
// lift the refusal, nor does -insecure-plaintext.
func TestCA4AuthRequired(t *testing.T) {
	if runAsMain() {
		return
	}
	ca := testcerts.NewAuthority(t, "test CA")
	certFile, keyFile := writePair(t, t.TempDir(), "serving", ca.Server(t, apiServerName))
	const wantFlags = "Set -auth-token-file, -auth-tokens-file, -tls-client-ca-file or -oidc-config-file, or -insecure-no-auth to serve them on purpose"
	for name, flags := range map[string][]string{
		"TLS":                 {"-tls-cert-file=" + certFile, "-tls-key-file=" + keyFile},
		"-insecure-plaintext": {"-insecure-plaintext"},
	} {
		out := exitMain(t, append([]string{"-listen=0.0.0.0:0"}, flags...)...)
		if !strings.Contains(out, noAuthRefusal) || !strings.Contains(out, wantFlags) {
			t.Errorf("%s: output lacks %q and %q:\n%s", name, noAuthRefusal, wantFlags, out)
		}
		if strings.Contains(out, plaintextRefusal) {
			t.Errorf("%s: output has %q:\n%s", name, plaintextRefusal, out)
		}
	}
}

// TestCA4AnonymousPrincipal checks CA-4 through main: on a loopback address
// without flags, and on an address that is not loopback with
// -insecure-no-auth, a caller without a credential is the principal
// anonymous. A policy that binds anonymous to team-a lets GetServerInfo
// through and names anonymous in the PermissionDenied for team-b.
func TestCA4AnonymousPrincipal(t *testing.T) {
	if runAsMain() {
		return
	}
	control := startControl(t)
	policy := testcerts.WriteFile(t, t.TempDir(), "policy.yaml", []byte("bindings:\n  - members: [anonymous]\n    atespaces: [team-a]\n"))
	for name, flags := range map[string][]string{
		"loopback":         {"-listen=127.0.0.1:0"},
		"insecure-no-auth": {"-listen=0.0.0.0:0", "-insecure-plaintext", "-insecure-no-auth"},
	} {
		t.Run(name, func(t *testing.T) {
			p := startMain(t, append([]string{"-ateapi=" + control, "-authz-policy-file=" + policy}, flags...)...)
			conn, err := grpc.NewClient(loopbackTo(t, p.addr), grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			client := ateenvv1alpha.NewEnvironmentServiceClient(conn)
			if _, err := client.GetServerInfo(ctx, &ateenvv1alpha.GetServerInfoRequest{}); err != nil {
				t.Errorf("GetServerInfo as anonymous bound to team-a: %v", err)
			}
			_, err = client.GetEnvironment(ctx, &ateenvv1alpha.GetEnvironmentRequest{Id: "e1", Atespace: "team-b"})
			if status.Code(err) != codes.PermissionDenied || !strings.Contains(err.Error(), `principal "anonymous"`) {
				t.Errorf("GetEnvironment in team-b: %v, want PermissionDenied for principal \"anonymous\"", err)
			}
		})
	}
}

// TestCheckListenerFlags checks the flag checks of CA-1, CA-3, CA-4, CA-5
// and CA-47 without a process.
func TestCheckListenerFlags(t *testing.T) {
	for name, tc := range map[string]struct {
		listen, cert, key, clientCA, token, tokens, oidc string
		plaintext, noAuth                                bool
		wantErr                                          []string
	}{
		"defaults":           {listen: "0.0.0.0:7777", wantErr: []string{plaintextRefusal, noAuthRefusal}},
		"empty host":         {listen: ":7777", wantErr: []string{plaintextRefusal, noAuthRefusal}},
		"pod IP":             {listen: "10.0.0.5:7777", wantErr: []string{plaintextRefusal, noAuthRefusal}},
		"loopback":           {listen: "127.0.0.1:7777"},
		"other loopback":     {listen: "127.0.0.2:7777"},
		"localhost":          {listen: "localhost:7777"},
		"IPv6 loopback":      {listen: "[::1]:7777"},
		"TLS and token":      {listen: ":7777", cert: "c", key: "k", token: "t"},
		"opt-ins":            {listen: ":7777", plaintext: true, noAuth: true},
		"plaintext opt-in":   {listen: ":7777", plaintext: true, wantErr: []string{noAuthRefusal}},
		"no-auth opt-in":     {listen: ":7777", noAuth: true, wantErr: []string{plaintextRefusal}},
		"TLS alone":          {listen: ":7777", cert: "c", key: "k", wantErr: []string{noAuthRefusal}},
		"token alone":        {listen: ":7777", token: "t", wantErr: []string{plaintextRefusal}},
		"TLS and no-auth":    {listen: ":7777", cert: "c", key: "k", noAuth: true},
		"plaintext, token":   {listen: ":7777", token: "t", plaintext: true},
		"cert alone":         {listen: ":7777", cert: "c", wantErr: []string{"set together"}},
		"key alone":          {listen: "127.0.0.1:7777", key: "k", wantErr: []string{"set together"}},
		"plaintext and TLS":  {listen: "127.0.0.1:7777", cert: "c", key: "k", plaintext: true, wantErr: []string{"-insecure-plaintext cannot be set with -tls-cert-file"}},
		"no-auth and token":  {listen: "127.0.0.1:7777", token: "t", noAuth: true, wantErr: []string{"-insecure-no-auth cannot be set with -auth-token-file"}},
		"client CA":          {listen: ":7777", cert: "c", key: "k", clientCA: "ca"},
		"client CA, no TLS":  {listen: "127.0.0.1:7777", clientCA: "ca", wantErr: []string{"-tls-client-ca-file needs -tls-cert-file"}},
		"no-auth, client CA": {listen: "127.0.0.1:7777", cert: "c", key: "k", clientCA: "ca", noAuth: true, wantErr: []string{"-insecure-no-auth cannot be set with -tls-client-ca-file"}},
		"OIDC":               {listen: ":7777", cert: "c", key: "k", oidc: "o"},
		"OIDC, plaintext":    {listen: ":7777", oidc: "o", plaintext: true},
		"no-auth, OIDC":      {listen: "127.0.0.1:7777", oidc: "o", noAuth: true, wantErr: []string{"-insecure-no-auth cannot be set with -oidc-config-file"}},
		"named tokens":       {listen: ":7777", cert: "c", key: "k", tokens: "n"},
		"named tokens alone": {listen: ":7777", tokens: "n", wantErr: []string{plaintextRefusal}},
		"tokens, plaintext":  {listen: ":7777", tokens: "n", plaintext: true},
		"no-auth, tokens":    {listen: "127.0.0.1:7777", tokens: "n", noAuth: true, wantErr: []string{"-insecure-no-auth cannot be set with -auth-tokens-file"}},
	} {
		err := checkListenerFlags(tc.listen, tc.cert, tc.key, tc.clientCA, tc.token, tc.tokens, tc.oidc, tc.plaintext, tc.noAuth)
		if len(tc.wantErr) == 0 {
			if err != nil {
				t.Errorf("%s: err = %v", name, err)
			}
			continue
		}
		if err == nil {
			t.Errorf("%s: err = nil, want %q", name, tc.wantErr)
			continue
		}
		for _, want := range tc.wantErr {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("%s: err = %v, want %q", name, err, want)
			}
		}
		for _, refusal := range []string{plaintextRefusal, noAuthRefusal} {
			if strings.Contains(err.Error(), refusal) && !slices.Contains(tc.wantErr, refusal) {
				t.Errorf("%s: err = %v, want no %q", name, err, refusal)
			}
		}
	}
}
