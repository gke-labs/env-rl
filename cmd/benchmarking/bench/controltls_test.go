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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/internaltest/testcerts"
)

// TestSL29BenchVerifiesTheControlPlane checks SL-29 and SL-30 through
// execute for bench measure (with and without -k8s, the two collectors that
// dial -ate-endpoint) and bench reap. With -ateapi-ca-file, the connection
// to -ate-endpoint completes the TLS handshake with a server whose
// certificate the bundle verifies for -ateapi-server-name (default
// api.ate-system.svc), although -ate-endpoint dials 127.0.0.1. It never
// completes it with a certificate from another CA, for another name, or
// expired. When verification is on, bench measure prints the ListActors
// error to stderr and keeps pod-count values while bench reap exits non-zero.
// A missing bundle, one with no certificate, an explicit
// -ateapi-skip-verify=true next to it, or any -ateapi-* flag without
// -ate-endpoint fails before dialing. Without -ateapi-ca-file, the default
// -ateapi-skip-verify completes the handshake with any certificate, and
// -ateapi-skip-verify=false verifies.
func TestSL29BenchVerifiesTheControlPlane(t *testing.T) {
	prev := measureKubeRunner
	measureKubeRunner = measureFakeKube{}
	t.Cleanup(func() { measureKubeRunner = prev })

	ca := testcerts.NewAuthority(t, "test servicedns")
	other := testcerts.NewAuthority(t, "another CA")
	expired := expiredServerCert(t, ca, ate.DefaultControlServerName)
	dir := t.TempDir()
	trust := testcerts.WriteFile(t, dir, "trust-bundle.pem", ca.PEM)
	notPEM := testcerts.WriteFile(t, dir, "not-pem.pem", []byte("not a certificate\n"))
	const otherName = "other.ate-system.svc"

	type cmdSpec struct {
		isMeasure   bool
		withAddr    func(t *testing.T, addr string) []string
		withoutAddr func(t *testing.T) []string
	}
	commands := map[string]cmdSpec{
		"measure": {
			isMeasure: true,
			withAddr: func(t *testing.T, addr string) []string {
				return []string{"measure", "-run-id", "sl29", "-ate-endpoint", addr, "-out", filepath.Join(t.TempDir(), "measurements.json")}
			},
			withoutAddr: func(t *testing.T) []string {
				return []string{"measure", "-run-id", "sl29", "-out", filepath.Join(t.TempDir(), "measurements.json")}
			},
		},
		"measure -k8s": {
			isMeasure: true,
			withAddr: func(t *testing.T, addr string) []string {
				return []string{"measure", "-k8s", "-scopes", "k8s,substrate", "-run-id", "sl29", "-ate-endpoint", addr, "-out", filepath.Join(t.TempDir(), "measurements.json")}
			},
			withoutAddr: func(t *testing.T) []string {
				return []string{"measure", "-k8s", "-scopes", "k8s,substrate", "-run-id", "sl29", "-out", filepath.Join(t.TempDir(), "measurements.json")}
			},
		},
		"reap": {
			withAddr: func(t *testing.T, addr string) []string {
				return []string{"reap", "-ate-endpoint", addr, "-atespace", "ate-env", "-prefix", "sl29-", "-timeout", "2s", "-poll-interval", "10ms"}
			},
			withoutAddr: func(t *testing.T) []string {
				return []string{"reap", "-atespace", "ate-env", "-prefix", "sl29-", "-timeout", "2s", "-poll-interval", "10ms"}
			},
		},
	}

	for cmdName, spec := range commands {
		t.Run(cmdName, func(t *testing.T) {
			// run runs the command against a TLS listener serving cert. The
			// listener speaks no gRPC, so the RPCs fail. Once the command
			// returns, run closes the listener and waits for every handshake
			// to finish, then returns the exit code, counts of completed,
			// failed and accepted connections, and the command's stderr.
			run := func(t *testing.T, cert tls.Certificate, flags ...string) (code int, ok, failed, accepted int32, stderr string) {
				t.Helper()
				lis, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatalf("Listen: %v", err)
				}
				defer lis.Close()
				var nOK, nFailed, nAccepted atomic.Int32
				var handlers sync.WaitGroup
				acceptDone := make(chan struct{})
				cfg := &tls.Config{Certificates: []tls.Certificate{cert}, NextProtos: []string{"h2"}}
				go func() {
					defer close(acceptDone)
					for {
						conn, err := lis.Accept()
						if err != nil {
							return
						}
						nAccepted.Add(1)
						handlers.Add(1)
						go func(c net.Conn) {
							defer handlers.Done()
							defer c.Close()
							_ = c.SetDeadline(time.Now().Add(3 * time.Second))
							if err := tls.Server(c, cfg).Handshake(); err != nil {
								nFailed.Add(1)
								return
							}
							nOK.Add(1)
						}(conn)
					}
				}()
				var out, errBuf bytes.Buffer
				code = execute(append(spec.withAddr(t, lis.Addr().String()), flags...), &out, &errBuf)
				lis.Close()
				<-acceptDone
				handlers.Wait()
				return code, nOK.Load(), nFailed.Load(), nAccepted.Load(), errBuf.String()
			}

			assertVerifyFailed := func(t *testing.T, code int, ok, failed int32, stderr string) {
				t.Helper()
				if ok != 0 || failed == 0 {
					t.Fatalf("handshakes: %d completed, %d failed; want 0 completed and at least 1 failed (stderr: %s)", ok, failed, stderr)
				}
				if !strings.Contains(stderr, "x509:") {
					t.Fatalf("stderr = %q, want x509 verification error", stderr)
				}
				if spec.isMeasure {
					if code != 0 {
						t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
					}
					if !strings.Contains(stderr, "ListActors") {
						t.Fatalf("stderr = %q, want ListActors error on stderr", stderr)
					}
				} else if code == 0 {
					t.Fatalf("exit code = 0, want non-zero (stderr: %s)", stderr)
				}
			}

			t.Run("trusted", func(t *testing.T) {
				if _, ok, _, _, stderr := run(t, ca.Server(t, ate.DefaultControlServerName), "-ateapi-ca-file="+trust); ok == 0 {
					t.Fatalf("no completed handshake with a certificate the bundle verifies for %s (stderr: %s)", ate.DefaultControlServerName, stderr)
				}
			})
			t.Run("another CA", func(t *testing.T) {
				code, ok, failed, _, stderr := run(t, other.Server(t, ate.DefaultControlServerName), "-ateapi-ca-file="+trust)
				assertVerifyFailed(t, code, ok, failed, stderr)
			})
			t.Run("another name", func(t *testing.T) {
				code, ok, failed, _, stderr := run(t, ca.Server(t, otherName), "-ateapi-ca-file="+trust)
				assertVerifyFailed(t, code, ok, failed, stderr)
			})
			t.Run("expired", func(t *testing.T) {
				code, ok, failed, _, stderr := run(t, expired, "-ateapi-ca-file="+trust)
				assertVerifyFailed(t, code, ok, failed, stderr)
			})
			t.Run("-ateapi-server-name", func(t *testing.T) {
				if _, ok, _, _, stderr := run(t, ca.Server(t, otherName), "-ateapi-ca-file="+trust, "-ateapi-server-name="+otherName); ok == 0 {
					t.Fatalf("no completed handshake with a certificate for -ateapi-server-name (stderr: %s)", stderr)
				}
			})
			t.Run("-ateapi-skip-verify=false next to it", func(t *testing.T) {
				if _, ok, _, _, stderr := run(t, ca.Server(t, ate.DefaultControlServerName), "-ateapi-ca-file="+trust, "-ateapi-skip-verify=false"); ok == 0 {
					t.Fatalf("no completed handshake with a certificate the bundle verifies (stderr: %s)", stderr)
				}
			})
			for name, flags := range map[string][]string{
				"bundle with no certificate":                   {"-ateapi-ca-file=" + notPEM},
				"missing bundle":                               {"-ateapi-ca-file=" + filepath.Join(dir, "missing.pem")},
				"explicit -ateapi-skip-verify=true next to it": {"-ateapi-ca-file=" + trust, "-ateapi-skip-verify=true"},
			} {
				t.Run(name, func(t *testing.T) {
					code, _, _, accepted, stderr := run(t, ca.Server(t, ate.DefaultControlServerName), flags...)
					if code == 0 {
						t.Fatalf("exit code = 0, want non-zero (stderr: %s)", stderr)
					}
					if !strings.Contains(stderr, "control plane TLS") {
						t.Fatalf("stderr = %q, want a control plane TLS error", stderr)
					}
					if accepted != 0 {
						t.Fatalf("control-plane listener accepted %d connection(s), want 0", accepted)
					}
				})
			}
			t.Run("no bundle skips verification", func(t *testing.T) {
				_, ok, _, _, stderr := run(t, other.Server(t, ate.DefaultControlServerName))
				if ok == 0 {
					t.Fatalf("no completed handshake under the default -ateapi-skip-verify (stderr: %s)", stderr)
				}
				if spec.isMeasure && stderr != "" {
					t.Fatalf("stderr = %q, want empty when verification is skipped", stderr)
				}
			})
			t.Run("no bundle with -ateapi-skip-verify=false verifies", func(t *testing.T) {
				code, ok, failed, _, stderr := run(t, other.Server(t, ate.DefaultControlServerName), "-ateapi-skip-verify=false")
				assertVerifyFailed(t, code, ok, failed, stderr)
			})
			t.Run("without -ate-endpoint", func(t *testing.T) {
				var out, errBuf bytes.Buffer
				if code := execute(spec.withoutAddr(t), &out, &errBuf); code != 0 {
					t.Fatalf("no flags without -ate-endpoint: exit code = %d, want 0 (stderr: %s)", code, errBuf.String())
				}
				for name, flags := range map[string][]string{
					"-ateapi-ca-file":        {"-ateapi-ca-file=" + trust},
					"-ateapi-server-name":    {"-ateapi-server-name=" + otherName},
					"-ateapi-skip-verify":    {"-ateapi-skip-verify=false"},
					"bundle and skip-verify": {"-ateapi-ca-file=" + trust, "-ateapi-skip-verify=true"},
				} {
					t.Run(name, func(t *testing.T) {
						var out, errBuf bytes.Buffer
						code := execute(append(spec.withoutAddr(t), flags...), &out, &errBuf)
						if code == 0 {
							t.Fatalf("exit code = 0, want non-zero (stderr: %s)", errBuf.String())
						}
						if !strings.Contains(errBuf.String(), "control plane TLS") || !strings.Contains(errBuf.String(), "-ate-endpoint") {
							t.Fatalf("stderr = %q, want a control plane TLS error naming -ate-endpoint", errBuf.String())
						}
					})
				}
			})
		})
	}
}

func expiredServerCert(t *testing.T, ca *testcerts.Authority, dnsName string) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(42),
		Subject:      pkix.Name{CommonName: dnsName},
		DNSNames:     []string{dnsName},
		NotBefore:    now.Add(-2 * time.Hour),
		NotAfter:     now.Add(-time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.Cert, &key.PublicKey, ca.Key)
	if err != nil {
		t.Fatalf("expired server certificate: %v", err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}
