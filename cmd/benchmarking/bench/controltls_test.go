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
	"crypto/tls"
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

// TestSL24BenchVerifiesTheControlPlane checks SL-24 and SL-25 through
// execute for bench measure (with and without -k8s, the two collectors that
// dial -ate-endpoint) and bench reap. With -ateapi-ca-file, the connection
// to -ate-endpoint completes the TLS handshake with a server whose
// certificate the bundle verifies for -ateapi-server-name (default
// api.ate-system.svc), although -ate-endpoint dials 127.0.0.1. It never
// completes it with a certificate from another CA or for another name. A
// missing bundle, one with no certificate, or an explicit
// -ateapi-skip-verify=true next to it fails before dialing. Without
// -ateapi-ca-file, the default -ateapi-skip-verify completes the handshake
// with any certificate, and -ateapi-skip-verify=false verifies.
func TestSL24BenchVerifiesTheControlPlane(t *testing.T) {
	prev := measureKubeRunner
	measureKubeRunner = measureFakeKube{}
	t.Cleanup(func() { measureKubeRunner = prev })

	ca := testcerts.NewAuthority(t, "test servicedns")
	other := testcerts.NewAuthority(t, "another CA")
	dir := t.TempDir()
	trust := testcerts.WriteFile(t, dir, "trust-bundle.pem", ca.PEM)
	notPEM := testcerts.WriteFile(t, dir, "not-pem.pem", []byte("not a certificate\n"))
	const otherName = "other.ate-system.svc"

	commands := map[string]func(t *testing.T, addr string) []string{
		"measure": func(t *testing.T, addr string) []string {
			return []string{"measure", "-run-id", "sl24", "-ate-endpoint", addr, "-out", filepath.Join(t.TempDir(), "measurements.json")}
		},
		"measure -k8s": func(t *testing.T, addr string) []string {
			return []string{"measure", "-k8s", "-scopes", "k8s,substrate", "-run-id", "sl24", "-ate-endpoint", addr, "-out", filepath.Join(t.TempDir(), "measurements.json")}
		},
		"reap": func(t *testing.T, addr string) []string {
			return []string{"reap", "-ate-endpoint", addr, "-atespace", "ate-env", "-prefix", "sl24-", "-timeout", "2s", "-poll-interval", "10ms"}
		},
	}

	for cmdName, base := range commands {
		t.Run(cmdName, func(t *testing.T) {
			// run runs the command against a TLS listener serving cert. The
			// listener speaks no gRPC, so the RPCs fail. Once the command
			// returns, run closes the listener and waits for every handshake
			// to finish, then returns the counts of completed, failed and
			// accepted connections, and the command's stderr.
			run := func(t *testing.T, cert tls.Certificate, flags ...string) (ok, failed, accepted int32, stderr string) {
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
				execute(append(base(t, lis.Addr().String()), flags...), &out, &errBuf)
				lis.Close()
				<-acceptDone
				handlers.Wait()
				return nOK.Load(), nFailed.Load(), nAccepted.Load(), errBuf.String()
			}

			t.Run("trusted", func(t *testing.T) {
				if ok, _, _, stderr := run(t, ca.Server(t, ate.DefaultControlServerName), "-ateapi-ca-file="+trust); ok == 0 {
					t.Fatalf("no completed handshake with a certificate the bundle verifies for %s (stderr: %s)", ate.DefaultControlServerName, stderr)
				}
			})
			t.Run("another CA", func(t *testing.T) {
				if ok, failed, _, stderr := run(t, other.Server(t, ate.DefaultControlServerName), "-ateapi-ca-file="+trust); ok != 0 || failed == 0 {
					t.Fatalf("handshakes: %d completed, %d failed; want 0 completed and at least 1 failed (stderr: %s)", ok, failed, stderr)
				}
			})
			t.Run("another name", func(t *testing.T) {
				if ok, failed, _, stderr := run(t, ca.Server(t, otherName), "-ateapi-ca-file="+trust); ok != 0 || failed == 0 {
					t.Fatalf("handshakes: %d completed, %d failed; want 0 completed and at least 1 failed (stderr: %s)", ok, failed, stderr)
				}
			})
			t.Run("-ateapi-server-name", func(t *testing.T) {
				if ok, _, _, stderr := run(t, ca.Server(t, otherName), "-ateapi-ca-file="+trust, "-ateapi-server-name="+otherName); ok == 0 {
					t.Fatalf("no completed handshake with a certificate for -ateapi-server-name (stderr: %s)", stderr)
				}
			})
			t.Run("-ateapi-skip-verify=false next to it", func(t *testing.T) {
				if ok, _, _, stderr := run(t, ca.Server(t, ate.DefaultControlServerName), "-ateapi-ca-file="+trust, "-ateapi-skip-verify=false"); ok == 0 {
					t.Fatalf("no completed handshake with a certificate the bundle verifies (stderr: %s)", stderr)
				}
			})
			for name, flags := range map[string][]string{
				"bundle with no certificate":                   {"-ateapi-ca-file=" + notPEM},
				"missing bundle":                               {"-ateapi-ca-file=" + filepath.Join(dir, "missing.pem")},
				"explicit -ateapi-skip-verify=true next to it": {"-ateapi-ca-file=" + trust, "-ateapi-skip-verify=true"},
			} {
				t.Run(name, func(t *testing.T) {
					_, _, accepted, stderr := run(t, ca.Server(t, ate.DefaultControlServerName), flags...)
					if !strings.Contains(stderr, "control plane TLS") {
						t.Fatalf("stderr = %q, want a control plane TLS error", stderr)
					}
					if accepted != 0 {
						t.Fatalf("control-plane listener accepted %d connection(s), want 0", accepted)
					}
				})
			}
			t.Run("no bundle skips verification", func(t *testing.T) {
				if ok, _, _, stderr := run(t, other.Server(t, ate.DefaultControlServerName)); ok == 0 {
					t.Fatalf("no completed handshake under the default -ateapi-skip-verify (stderr: %s)", stderr)
				}
			})
			t.Run("no bundle with -ateapi-skip-verify=false verifies", func(t *testing.T) {
				if ok, failed, _, stderr := run(t, other.Server(t, ate.DefaultControlServerName), "-ateapi-skip-verify=false"); ok != 0 || failed == 0 {
					t.Fatalf("handshakes: %d completed, %d failed under -ateapi-skip-verify=false with an unknown CA; want 0 completed and at least 1 failed (stderr: %s)", ok, failed, stderr)
				}
			})
		})
	}
}
