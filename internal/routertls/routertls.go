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

// Package routertls is the client side of ate-env-api's TLS connections to the
// atenet router. Since Substrate v0.6.0 the router serves only TLS listeners,
// HTTPS for the guest's gRPC and a TLS CONNECT listener for other ports, and
// each requires a client certificate whose SPIFFE ID is on the router's
// ingress allow-list. The certificate is the pod identity credential bundle
// the kubelet projects into the pod: the signer issues it for 24 hours and
// the kubelet renews it 30 minutes before expiry. The router's own serving
// certificate chains to the servicedns trust bundle. Both files are checked
// at every handshake and parsed again when they change, so a rotation needs
// no restart.
//
// ServingConfig is the server side of ate-env-api's own listener: it presents
// the certificate of -tls-cert-file and -tls-key-file and reloads them on
// change in the same way. VerifyClientCertificates adds the client CAs of
// -tls-client-ca-file.
package routertls

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"google.golang.org/grpc/credentials"
)

// Options name the files and the router.
type Options struct {
	// CredentialBundleFile is a PEM file holding the client certificate chain
	// and its private key: the credential bundle of the pod identity signer
	// (podidentity.podcert.ate.dev/identity). Required.
	CredentialBundleFile string
	// TrustBundleFile is a PEM file with the CAs that sign the router's
	// serving certificate: the servicedns trust bundle. Required.
	TrustBundleFile string
	// ServerName is the name the router's serving certificate must carry,
	// its Service DNS name, e.g. atenet-router.ate-system.svc. Required.
	ServerName string
}

// SPIFFEID is the identity the pod identity signer gives a pod: what the
// router's --ingress-allowed-spiffe-ids must list for ate-env-api.
func SPIFFEID(namespace, serviceAccount string) string {
	return fmt.Sprintf("spiffe://cluster.local/ns/%s/sa/%s", namespace, serviceAccount)
}

// Identity is the SPIFFE ID the credential bundle's certificate carries, its
// URI SAN: what the router's allow-list must hold.
func (o Options) Identity() (string, error) {
	cert, err := loadBundle(o.CredentialBundleFile)
	if err != nil {
		return "", err
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return "", fmt.Errorf("routertls: parsing the client certificate: %w", err)
	}
	if len(leaf.URIs) == 0 {
		return "", fmt.Errorf("routertls: the client certificate in %s carries no SPIFFE ID (URI SAN)", o.CredentialBundleFile)
	}
	return leaf.URIs[0].String(), nil
}

// RejectedCertificate reports whether err is the router turning the client
// certificate away: its SPIFFE ID is not on the ingress allow-list, the
// router does not trust the CA that signed it, or it is not valid. The router
// sends a TLS alert, which Go reports on the first read or write after the
// handshake as "remote error: tls: ...", inside a gRPC Unavailable or a plain
// error, so the text identifies it; the alert names which. No wait or retry
// fixes it.
func RejectedCertificate(err error) bool {
	return err != nil && strings.Contains(err.Error(), "remote error: tls:")
}

// TransportCredentials wraps credentials.NewTLS(cfg) so gRPC client dials
// report post-handshake TLS 1.3 alerts. In TLS 1.3 the client finishes
// Handshake before the router verifies the client certificate. grpc-go then
// writes the HTTP/2 client preface and flushes the initial SETTINGS frame
// before awaiting its reader goroutine. If the router has already sent a TLS
// alert and closed the socket, the second write fails with EPIPE and hides
// the alert. When a write fails before any peer bytes arrive, alertConn
// performs a short-deadline read to return a pending TLS alert.
func TransportCredentials(cfg *tls.Config) credentials.TransportCredentials {
	return &alertCreds{TransportCredentials: credentials.NewTLS(cfg)}
}

type alertCreds struct {
	credentials.TransportCredentials
}

func (c *alertCreds) ClientHandshake(ctx context.Context, authority string, rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	conn, info, err := c.TransportCredentials.ClientHandshake(ctx, authority, rawConn)
	if err != nil {
		return nil, nil, err
	}
	return wrapAlertConn(conn), info, nil
}

func (c *alertCreds) Clone() credentials.TransportCredentials {
	return &alertCreds{TransportCredentials: c.TransportCredentials.Clone()}
}

type sysConn = syscall.Conn

type alertConn struct {
	net.Conn
	probeDone atomic.Bool
}

type alertSyscallConn struct {
	*alertConn
	sysConn
}

func wrapAlertConn(conn net.Conn) net.Conn {
	ac := &alertConn{Conn: conn}
	if sc, ok := conn.(syscall.Conn); ok {
		return &alertSyscallConn{alertConn: ac, sysConn: sc}
	}
	return ac
}

const postHandshakeAlertReadTimeout = 50 * time.Millisecond

func (c *alertConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if n > 0 {
		c.probeDone.Store(true)
	}
	return n, err
}

func (c *alertConn) Write(b []byte) (int, error) {
	n, err := c.Conn.Write(b)
	if err == nil || RejectedCertificate(err) || errors.Is(err, net.ErrClosed) || errors.Is(err, os.ErrDeadlineExceeded) || c.probeDone.Swap(true) {
		return n, err
	}
	_ = c.Conn.SetReadDeadline(time.Now().Add(postHandshakeAlertReadTimeout))
	var one [1]byte
	if _, rerr := c.Conn.Read(one[:]); RejectedCertificate(rerr) {
		return n, rerr
	}
	return n, err
}

// RejectionAdvice is what an operator must check when the router rejects
// the certificate, for error messages.
const RejectionAdvice = "the router must list the API's SPIFFE ID in --ingress-allowed-spiffe-ids (ATE_INGRESS_ALLOWED_SPIFFE_IDS for ate-setup) and trust the podidentity signer, and the certificate must be current"

// Config returns the TLS configuration for the router's listeners. It parses
// both files once, so a missing or unreadable file fails at startup rather
// than at the first connection, and again whenever they change.
func (o Options) Config() (*tls.Config, error) {
	switch {
	case o.CredentialBundleFile == "":
		return nil, errors.New("routertls: the credential bundle file is required")
	case o.TrustBundleFile == "":
		return nil, errors.New("routertls: the trust bundle file is required")
	case o.ServerName == "":
		return nil, errors.New("routertls: the server name is required")
	}
	bundle := &cached[*tls.Certificate]{path: o.CredentialBundleFile, what: "credential bundle", parse: parseBundle}
	roots := &cached[*x509.CertPool]{path: o.TrustBundleFile, what: "trust bundle", parse: parsePool}
	if _, err := bundle.get(); err != nil {
		return nil, err
	}
	if _, err := roots.get(); err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: o.ServerName,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return bundle.get()
		},
		// The chain is verified in VerifyConnection against the trust bundle
		// as it is at that moment, so a rotated CA is honored without a
		// restart; InsecureSkipVerify only turns off the built-in check that
		// would use a pool fixed at startup. VerifyConnection also runs on a
		// resumed session, which VerifyPeerCertificate would skip.
		InsecureSkipVerify: true,
		VerifyConnection: func(cs tls.ConnectionState) error {
			pool, err := roots.get()
			if err != nil {
				return err
			}
			return verifyPeer(cs, pool, o.ServerName, "the router")
		},
	}, nil
}

// ServerTrustConfig returns a TLS client configuration that verifies the
// server's certificate against the CAs in trustBundleFile, for serverName,
// and presents no client certificate. peer names the server in errors, e.g.
// "the control plane". As in Config, the file is parsed at once, so a
// missing or unreadable file fails at startup, and again whenever it
// changes, so a rotated CA is honored without a restart.
func ServerTrustConfig(trustBundleFile, serverName, peer string) (*tls.Config, error) {
	switch {
	case trustBundleFile == "":
		return nil, errors.New("routertls: the trust bundle file is required")
	case serverName == "":
		return nil, errors.New("routertls: the server name is required")
	}
	roots := &cached[*x509.CertPool]{path: trustBundleFile, what: "trust bundle", parse: parsePool}
	if _, err := roots.get(); err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: serverName,
		// See Config: the chain is verified in VerifyConnection against the
		// bundle as it is at that moment.
		InsecureSkipVerify: true,
		VerifyConnection: func(cs tls.ConnectionState) error {
			pool, err := roots.get()
			if err != nil {
				return err
			}
			return verifyPeer(cs, pool, serverName, peer)
		},
	}, nil
}

// APIClientConfig returns the TLS configuration of a client of ate-env-api
// for env.ClientOptions.TLSConfig. caFile is a PEM trust bundle that
// replaces the system roots, serverName the name the server certificate
// must hold instead of the endpoint's host, and clientCertFile a PEM
// credential bundle (certificate chain and key in one file) the client
// presents. Each may be empty. It reads the files once, for short-lived
// callers such as the CLI.
func APIClientConfig(caFile, serverName, clientCertFile string) (*tls.Config, error) {
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: serverName}
	if caFile != "" {
		b, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("routertls: reading the trust bundle: %w", err)
		}
		if cfg.RootCAs, err = parsePool(caFile, b); err != nil {
			return nil, err
		}
	}
	if clientCertFile != "" {
		cert, err := loadBundle(clientCertFile)
		if err != nil {
			return nil, err
		}
		cfg.Certificates = []tls.Certificate{*cert}
	}
	return cfg, nil
}

// cached is a parsed PEM file, parsed again only when the path resolves to
// another file, or the file's size or modification time changed: the
// kubelet rewrites a projected file on rotation, and the handshake per
// environment must not reparse it otherwise.
type cached[T any] struct {
	path, what string
	parse      func(path string, b []byte) (T, error)

	mu    sync.Mutex
	info  os.FileInfo
	value T
	ok    bool
}

func (c *cached[T]) get() (T, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var zero T
	st, err := os.Stat(c.path)
	if err != nil {
		return zero, fmt.Errorf("routertls: reading the %s: %w", c.what, err)
	}
	if c.ok && unchanged(st, c.info) {
		return c.value, nil
	}
	b, err := os.ReadFile(c.path)
	if err != nil {
		return zero, fmt.Errorf("routertls: reading the %s: %w", c.what, err)
	}
	v, err := c.parse(c.path, b)
	if err != nil {
		return zero, err
	}
	c.info, c.value, c.ok = st, v, true
	return v, nil
}

// unchanged reports whether st describes the file that old described, with
// the same size and modification time. SameFile catches a symlink swapped to
// another file (the kubelet's ..data swap) whose size and modification time
// match the old one.
func unchanged(st, old os.FileInfo) bool {
	return st != nil && old != nil && os.SameFile(st, old) && st.ModTime().Equal(old.ModTime()) && st.Size() == old.Size()
}

// ServingConfig returns the TLS configuration of a listener that presents
// the certificate chain in certFile with the private key in keyFile, which
// can be one file holding both. It serves TLS 1.2 and later, with ALPN h2 and
// http/1.1. Both files are parsed at once, so a missing file or a pair that
// does not parse or match fails at startup. Each handshake checks both
// files and parses them again after either changed, so a rotation needs no
// restart. A change that does not parse or match keeps the last good
// certificate, and logf reports each new error once. A certificate that is
// expired or not yet valid still loads, and logf reports it at each load.
func ServingConfig(certFile, keyFile string, logf func(format string, args ...any)) (*tls.Config, error) {
	switch {
	case certFile == "":
		return nil, errors.New("routertls: the serving certificate file is required")
	case keyFile == "":
		return nil, errors.New("routertls: the serving key file is required")
	}
	sc := &servingCert{certFile: certFile, keyFile: keyFile, logf: logf}
	if _, err := sc.get(); err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion: tls.VersionTLS12,
		NextProtos: []string{"h2", "http/1.1"},
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			return sc.get()
		},
	}, nil
}

// VerifyClientCertificates makes cfg, a ServingConfig, request a client
// certificate at each handshake and verify one that the client sends against
// the CAs in clientCAFile, for client authentication. A client that sends
// none completes the handshake, and one whose certificate does not verify
// fails it. The file is parsed at once, so a missing file, one with no
// certificate, or one with an incomplete or invalid PEM block fails at
// startup. Each handshake checks the file and parses it again after it
// changed, so a rotation needs no restart. A change that does not parse
// completely keeps the last good bundle, and logf reports each new error
// once.
func VerifyClientCertificates(cfg *tls.Config, clientCAFile string, logf func(format string, args ...any)) error {
	if clientCAFile == "" {
		return errors.New("routertls: the client CA file is required")
	}
	cas := &clientCAPool{path: clientCAFile, logf: logf}
	if _, err := cas.get(); err != nil {
		return err
	}
	// The chain is verified in VerifyConnection against the bundle as it is
	// at that moment, as in Config; tls.VerifyClientCertIfGiven would use a
	// pool fixed at startup. VerifyConnection also runs on a resumed
	// session.
	cfg.ClientAuth = tls.RequestClientCert
	cfg.VerifyConnection = func(cs tls.ConnectionState) error {
		if len(cs.PeerCertificates) == 0 {
			return nil
		}
		pool, err := cas.get()
		if err != nil {
			return err
		}
		intermediates := x509.NewCertPool()
		for _, c := range cs.PeerCertificates[1:] {
			intermediates.AddCert(c)
		}
		if _, err := cs.PeerCertificates[0].Verify(x509.VerifyOptions{
			Roots:         pool,
			Intermediates: intermediates,
			KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		}); err != nil {
			return fmt.Errorf("routertls: verifying the client certificate: %w", err)
		}
		return nil
	}
	return nil
}

// clientCAPool is the bundle of VerifyClientCertificates, parsed again only
// when the file changed (see unchanged), and kept when the new file does not
// parse.
type clientCAPool struct {
	path string
	logf func(format string, args ...any)

	mu      sync.Mutex
	info    os.FileInfo
	pool    *x509.CertPool
	lastErr string
}

func (c *clientCAPool) get() (*x509.CertPool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	st, err := os.Stat(c.path)
	if err == nil && c.pool != nil && unchanged(st, c.info) {
		return c.pool, nil
	}
	var pool *x509.CertPool
	if err == nil {
		var b []byte
		if b, err = os.ReadFile(c.path); err == nil {
			pool, err = parseClientCAPool(c.path, b)
		}
	}
	if err != nil {
		err = fmt.Errorf("routertls: client CA bundle: %w", err)
		if c.pool == nil {
			return nil, err
		}
		// A file that stats but does not parse is not parsed again until
		// it changes once more.
		c.info = st
		if err.Error() != c.lastErr {
			c.lastErr = err.Error()
			c.logf("%v; keeping the last good bundle", err)
		}
		return c.pool, nil
	}
	c.info, c.pool, c.lastErr = st, pool, ""
	return pool, nil
}

// servingCert is the certificate of ServingConfig, parsed again only when
// the cert or key file changed (see unchanged), and kept when the new files
// do not load.
type servingCert struct {
	certFile, keyFile string
	logf              func(format string, args ...any)

	mu                sync.Mutex
	certInfo, keyInfo os.FileInfo
	cert              *tls.Certificate
	lastErr           string
	// warned is set once the validity warning is logged for cert.
	warned bool
}

func (s *servingCert) get() (*tls.Certificate, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	certInfo, err := os.Stat(s.certFile)
	var keyInfo os.FileInfo
	if err == nil {
		keyInfo, err = os.Stat(s.keyFile)
	}
	if err == nil && s.cert != nil && unchanged(certInfo, s.certInfo) && unchanged(keyInfo, s.keyInfo) {
		s.warnIfInvalid()
		return s.cert, nil
	}
	var cert tls.Certificate
	if err == nil {
		cert, err = tls.LoadX509KeyPair(s.certFile, s.keyFile)
	}
	if err != nil {
		err = fmt.Errorf("routertls: serving certificate %s with key %s: %w", s.certFile, s.keyFile, err)
		if s.cert == nil {
			return nil, err
		}
		// Files that stat but do not load are not parsed again until
		// they change once more.
		s.certInfo, s.keyInfo = certInfo, keyInfo
		if err.Error() != s.lastErr {
			s.lastErr = err.Error()
			s.logf("%v; keeping the last good certificate", err)
		}
		s.warnIfInvalid()
		return s.cert, nil
	}
	s.certInfo, s.keyInfo, s.cert, s.lastErr, s.warned = certInfo, keyInfo, &cert, "", false
	s.warnIfInvalid()
	return s.cert, nil
}

// warnIfInvalid logs once per loaded certificate when it is expired or not
// yet valid: at load, or at the first handshake after it expires while the
// files do not change. Clients refuse such a certificate, and the log line
// helps an operator find a rotation that stopped. Called with mu held.
func (s *servingCert) warnIfInvalid() {
	leaf := s.cert.Leaf
	if s.warned || leaf == nil {
		return
	}
	if now := time.Now(); now.After(leaf.NotAfter) || now.Before(leaf.NotBefore) {
		s.warned = true
		s.logf("routertls: WARNING: serving certificate %s is valid from %s to %s, not now; clients refuse the handshake",
			s.certFile, leaf.NotBefore.UTC().Format(time.RFC3339), leaf.NotAfter.UTC().Format(time.RFC3339))
	}
}

// verifyPeer verifies the server's certificate chain against roots, for
// serverName. peer names the server in errors.
func verifyPeer(cs tls.ConnectionState, roots *x509.CertPool, serverName, peer string) error {
	certs := cs.PeerCertificates
	if len(certs) == 0 {
		return fmt.Errorf("routertls: %s presented no certificate", peer)
	}
	intermediates := x509.NewCertPool()
	for _, c := range certs[1:] {
		intermediates.AddCert(c)
	}
	_, err := certs[0].Verify(x509.VerifyOptions{
		Roots:         roots,
		Intermediates: intermediates,
		DNSName:       serverName,
		KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	if err != nil {
		return fmt.Errorf("routertls: verifying the certificate of %s for %s: %w", peer, serverName, err)
	}
	return nil
}

// loadBundle reads a PEM credential bundle once: the certificate chain and
// the key in one file, in either order.
func loadBundle(path string) (*tls.Certificate, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("routertls: reading the credential bundle: %w", err)
	}
	return parseBundle(path, b)
}

func parseBundle(path string, b []byte) (*tls.Certificate, error) {
	cert, err := tls.X509KeyPair(b, b)
	if err != nil {
		return nil, fmt.Errorf("routertls: credential bundle %s: %w", path, err)
	}
	return &cert, nil
}

func parsePool(path string, b []byte) (*x509.CertPool, error) {
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(b) {
		return nil, fmt.Errorf("routertls: trust bundle %s holds no certificate", path)
	}
	return pool, nil
}

// parseClientCAPool parses every PEM block in b as an X.509 certificate.
// A truncated, corrupt or non-certificate PEM block fails the whole bundle
// so a partial write keeps the last good bundle instead of dropping a CA.
func parseClientCAPool(path string, b []byte) (*x509.CertPool, error) {
	pool := x509.NewCertPool()
	rest := b
	n := 0
	for {
		block, next := pem.Decode(rest)
		if block == nil {
			if bytes.Contains(rest, []byte("-----BEGIN")) || bytes.Contains(rest, []byte("-----END")) {
				return nil, fmt.Errorf("routertls: trust bundle %s holds an incomplete or corrupt PEM block", path)
			}
			break
		}
		consumed := rest[:len(rest)-len(next)]
		if bytes.Count(consumed, []byte("-----BEGIN")) != 1 || bytes.Count(consumed, []byte("-----END")) != 1 {
			return nil, fmt.Errorf("routertls: trust bundle %s holds a corrupt PEM block", path)
		}
		if block.Type != "CERTIFICATE" {
			return nil, fmt.Errorf("routertls: trust bundle %s holds unexpected PEM block %q", path, block.Type)
		}
		if len(block.Headers) != 0 {
			return nil, fmt.Errorf("routertls: trust bundle %s holds a certificate block with PEM headers", path)
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("routertls: trust bundle %s holds an invalid certificate: %w", path, err)
		}
		pool.AddCert(cert)
		n++
		rest = next
	}
	if n == 0 {
		return nil, fmt.Errorf("routertls: trust bundle %s holds no certificate", path)
	}
	return pool, nil
}
