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
	"crypto/tls"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/internaltest/testcerts"
)

// TestSL19RunVerifiesTheControlPlane checks SL-19 and SL-20 through runCmd
// with -access direct. With -ateapi-ca-file, the control plane connection
// completes the TLS handshake with a server whose certificate the bundle
// verifies for -ateapi-server-name (default api.ate-system.svc), although
// -control-addr dials 127.0.0.1. It never completes it with a certificate
// from another CA or for another name. A missing bundle, one with no
// certificate, or an explicit -ateapi-skip-verify=true next to it fails
// before dialing. Without -ateapi-ca-file, the default -ateapi-skip-verify
// completes the handshake with any certificate, and -ateapi-skip-verify=false
// verifies.
func TestSL19RunVerifiesTheControlPlane(t *testing.T) {
	const digest = "sha256:" + "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	ca := testcerts.NewAuthority(t, "test servicedns")
	other := testcerts.NewAuthority(t, "another CA")
	dir := t.TempDir()
	trust := testcerts.WriteFile(t, dir, "trust-bundle.pem", ca.PEM)
	notPEM := testcerts.WriteFile(t, dir, "not-pem.pem", []byte("not a certificate\n"))
	const otherName = "other.ate-system.svc"
	manifest := filepath.Join(dir, "cmd.jsonl")
	if err := os.WriteFile(manifest, []byte(`{"kind":"command","instance_id":"a","image":"reg/a@`+digest+`","command":"true"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// run runs one direct eval task against a TLS listener serving cert.
	// The task fails, since the listener speaks no gRPC. Once runCmd
	// returns, run closes the listener and waits for every handshake to
	// finish, then returns the counts of completed, failed and accepted
	// connections, and runCmd's error.
	run := func(t *testing.T, cert tls.Certificate, flags ...string) (ok, failed, accepted int32, runErr error) {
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
		args := append([]string{
			"-dataset", manifest, "-mode", "eval", "-width", "1",
			"-run-id", "sl19", "-out", filepath.Join(t.TempDir(), "events.jsonl"),
			"-access", "direct", "-control-addr", lis.Addr().String(),
			"-create-timeout", "1s", "-wake-budget", "1s",
		}, flags...)
		runErr = runCmd(args)
		lis.Close()
		<-acceptDone
		handlers.Wait()
		return nOK.Load(), nFailed.Load(), nAccepted.Load(), runErr
	}

	t.Run("trusted", func(t *testing.T) {
		if ok, _, _, err := run(t, ca.Server(t, ate.DefaultControlServerName), "-ateapi-ca-file="+trust); ok == 0 {
			t.Fatalf("no completed handshake with a certificate the bundle verifies for %s (runCmd: %v)", ate.DefaultControlServerName, err)
		}
	})
	t.Run("another CA", func(t *testing.T) {
		if ok, failed, _, err := run(t, other.Server(t, ate.DefaultControlServerName), "-ateapi-ca-file="+trust); ok != 0 || failed == 0 {
			t.Fatalf("handshakes: %d completed, %d failed; want 0 completed and at least 1 failed (runCmd: %v)", ok, failed, err)
		}
	})
	t.Run("another name", func(t *testing.T) {
		if ok, failed, _, err := run(t, ca.Server(t, otherName), "-ateapi-ca-file="+trust); ok != 0 || failed == 0 {
			t.Fatalf("handshakes: %d completed, %d failed; want 0 completed and at least 1 failed (runCmd: %v)", ok, failed, err)
		}
	})
	t.Run("-ateapi-server-name", func(t *testing.T) {
		if ok, _, _, err := run(t, ca.Server(t, otherName), "-ateapi-ca-file="+trust, "-ateapi-server-name="+otherName); ok == 0 {
			t.Fatalf("no completed handshake with a certificate for -ateapi-server-name (runCmd: %v)", err)
		}
	})
	t.Run("-ateapi-skip-verify=false next to it", func(t *testing.T) {
		if ok, _, _, err := run(t, ca.Server(t, ate.DefaultControlServerName), "-ateapi-ca-file="+trust, "-ateapi-skip-verify=false"); ok == 0 {
			t.Fatalf("no completed handshake with a certificate the bundle verifies (runCmd: %v)", err)
		}
	})
	for name, flags := range map[string][]string{
		"bundle with no certificate":                   {"-ateapi-ca-file=" + notPEM},
		"missing bundle":                               {"-ateapi-ca-file=" + filepath.Join(dir, "missing.pem")},
		"explicit -ateapi-skip-verify=true next to it": {"-ateapi-ca-file=" + trust, "-ateapi-skip-verify=true"},
	} {
		t.Run(name, func(t *testing.T) {
			_, _, accepted, err := run(t, ca.Server(t, ate.DefaultControlServerName), flags...)
			if err == nil || !strings.Contains(err.Error(), "control plane TLS") {
				t.Fatalf("runCmd = %v, want a control plane TLS error", err)
			}
			if accepted != 0 {
				t.Fatalf("control-plane listener accepted %d connection(s), want 0", accepted)
			}
		})
	}
	t.Run("no bundle skips verification", func(t *testing.T) {
		if ok, _, _, err := run(t, other.Server(t, ate.DefaultControlServerName)); ok == 0 {
			t.Fatalf("no completed handshake under the default -ateapi-skip-verify (runCmd: %v)", err)
		}
	})
	t.Run("no bundle with -ateapi-skip-verify=false verifies", func(t *testing.T) {
		if ok, failed, _, err := run(t, other.Server(t, ate.DefaultControlServerName), "-ateapi-skip-verify=false"); ok != 0 || failed == 0 {
			t.Fatalf("handshakes: %d completed, %d failed under -ateapi-skip-verify=false with an unknown CA; want 0 completed and at least 1 failed (runCmd: %v)", ok, failed, err)
		}
	})
}
