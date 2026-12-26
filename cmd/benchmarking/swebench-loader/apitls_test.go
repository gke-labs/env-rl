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
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/benchmarking/schema"
	"github.com/agent-substrate/env/internal/benchmarking/swebench"
	"github.com/agent-substrate/env/internal/internaltest/testcerts"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

// countingListener counts the connections it accepts.
type countingListener struct {
	net.Listener
	n *atomic.Int32
}

func (l countingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		l.n.Add(1)
	}
	return c, err
}

// countingCreates counts the CreateEnvironment calls and refuses them.
type countingCreates struct {
	ateenvv1alpha.UnimplementedEnvironmentServiceServer
	n *atomic.Int32
}

func (c countingCreates) CreateEnvironment(context.Context, *ateenvv1alpha.CreateEnvironmentRequest) (*ateenvv1alpha.CreateEnvironmentResponse, error) {
	c.n.Add(1)
	return nil, status.Error(codes.InvalidArgument, "refused by the test")
}

func (c countingCreates) EnsureImageTemplate(context.Context, *ateenvv1alpha.EnsureImageTemplateRequest) (*ateenvv1alpha.ImageStatus, error) {
	c.n.Add(1)
	return nil, status.Error(codes.InvalidArgument, "refused by the test")
}

func (c countingCreates) DeleteEnvironment(context.Context, *ateenvv1alpha.DeleteEnvironmentRequest) (*ateenvv1alpha.DeleteEnvironmentResponse, error) {
	c.n.Add(1)
	return &ateenvv1alpha.DeleteEnvironmentResponse{}, nil
}

// TestCA12SWEBenchLoaderTLSFlags checks CA-12 for swebench-loader: with an
// https:// -endpoint, -tls-ca-file and -tls-server-name set the roots and
// the name the client of ate-env-api verifies: runCmd completes a handshake
// with a gRPC server over TLS, and the configuration fails with another CA,
// without the name (the client then checks the endpoint's host) and with
// the system roots. The flags with a plaintext -endpoint, or with a driver
// that does not dial ate-env-api, are an error before any dial, in run and
// in preflight.
func TestCA12SWEBenchLoaderTLSFlags(t *testing.T) {
	const digest = "sha256:" + "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	const name = "ate-env-api.ate-env.svc"
	ca := testcerts.NewAuthority(t, "test servicedns")
	other := testcerts.NewAuthority(t, "another CA")
	dir := t.TempDir()
	trust := testcerts.WriteFile(t, dir, "ca.pem", ca.PEM)
	manifest := filepath.Join(dir, "cmd.jsonl")
	if err := os.WriteFile(manifest, []byte(`{"kind":"command","instance_id":"a","image":"reg/a@`+digest+`","command":"true"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// run runs one eval task through ate-env-api at a gRPC server over TLS
	// with cert, with -endpoint built by endpoint from its address. It
	// returns how many CreateEnvironment calls reached the server, which
	// needs a completed handshake, how many connections it accepted, and
	// runCmd's error.
	run := func(t *testing.T, cert tls.Certificate, endpoint func(addr string) string, flags ...string) (ok, accepted int32, runErr error) {
		t.Helper()
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		var nOK, nAccepted atomic.Int32
		srv := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{cert}})))
		ateenvv1alpha.RegisterEnvironmentServiceServer(srv, countingCreates{n: &nOK})
		go srv.Serve(countingListener{lis, &nAccepted})
		defer srv.Stop()
		args := append([]string{
			"-dataset", manifest, "-mode", "eval", "-width", "1",
			"-run-id", "ca12", "-out", filepath.Join(t.TempDir(), "events.jsonl"),
			"-endpoint", endpoint(lis.Addr().String()), "-connections", "1",
			"-create-timeout", "1s", "-wake-budget", "1s",
		}, flags...)
		runErr = runCmd(args)
		return nOK.Load(), nAccepted.Load(), runErr
	}
	https := func(addr string) string { return "https://" + addr }

	if ok, _, err := run(t, ca.Server(t, name), https, "-tls-ca-file", trust, "-tls-server-name", name); ok == 0 {
		t.Fatalf("no CreateEnvironment over TLS with a certificate the bundle verifies for -tls-server-name (runCmd: %v)", err)
	}

	// swebench.APITLSConfig verifies against the bundle for the name, or for the
	// host of the endpoint without -tls-server-name, or against the system
	// roots without -tls-ca-file.
	handshake := func(t *testing.T, cert tls.Certificate, cfg *tls.Config) error {
		t.Helper()
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer lis.Close()
		go func() {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			defer c.Close()
			_ = tls.Server(c, &tls.Config{Certificates: []tls.Certificate{cert}}).Handshake()
		}()
		conn, err := tls.Dial("tcp", lis.Addr().String(), cfg)
		if err == nil {
			conn.Close()
		}
		return err
	}
	for _, tc := range []struct {
		name          string
		cert          tls.Certificate
		ca, server    string
		wantHandshake bool
	}{
		{"trusted", ca.Server(t, name), trust, name, true},
		{"another CA", other.Server(t, name), trust, name, false},
		{"no server name", ca.Server(t, name), trust, "", false},
		{"system roots", ca.Server(t, name), "", name, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := swebench.APITLSConfig(tc.ca, tc.server, "https://127.0.0.1:7777")
			if err != nil {
				t.Fatal(err)
			}
			if cfg.ServerName == "" {
				cfg = cfg.Clone()
				cfg.ServerName = "127.0.0.1" // as grpc does from the endpoint
			}
			if err := handshake(t, tc.cert, cfg); (err == nil) != tc.wantHandshake {
				t.Fatalf("handshake = %v, want success %v", err, tc.wantHandshake)
			}
		})
	}
	if cfg, err := swebench.APITLSConfig("", "", "127.0.0.1:7777"); cfg != nil || err != nil {
		t.Errorf("swebench.APITLSConfig with no flags = %v, %v; want nil, nil", cfg, err)
	}
	for _, tc := range []struct {
		name     string
		endpoint func(string) string
		flags    []string
		want     string
	}{
		{"http://", func(a string) string { return "http://" + a }, []string{"-tls-ca-file", trust}, "https://"},
		{"host:port", func(a string) string { return a }, []string{"-tls-server-name", name}, "https://"},
		{"missing bundle", https, []string{"-tls-ca-file", filepath.Join(dir, "missing.pem")}, "missing.pem"},
		{"agent-sandbox", https, []string{"-tls-ca-file", trust, "-backend", "agent-sandbox"}, "apply only to ate-env-api"},
		{"direct", https, []string{"-tls-ca-file", trust, "-access", "direct"}, "apply only to ate-env-api"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, accepted, err := run(t, ca.Server(t, name), tc.endpoint, tc.flags...)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("runCmd = %v, want an error containing %q", err, tc.want)
			}
			if accepted != 0 {
				t.Fatalf("the listener accepted %d connection(s), want 0", accepted)
			}
		})
	}

	t.Run("preflight with a plaintext endpoint", func(t *testing.T) {
		pdir, _, plan, _ := preflightRunFixture(t)
		testPreflightBackend = nil
		var stderr bytes.Buffer
		err := preflightCmd([]string{"-plan", plan, "-events-dir", filepath.Join(pdir, "events"),
			"-endpoint", "127.0.0.1:1", "-tls-ca-file", trust}, &stderr)
		if err == nil || !strings.Contains(err.Error(), "https://") {
			t.Fatalf("preflight -tls-ca-file with a plaintext -endpoint = %v, want an error that names https://", err)
		}
	})

	t.Run("preflight over TLS", func(t *testing.T) {
		runPreflight := func(t *testing.T, flags ...string) (int32, error) {
			t.Helper()
			pdir, _, plan, _ := preflightRunFixture(t)
			testPreflightBackend = nil
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			var nOK atomic.Int32
			srv := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{ca.Server(t, name)}})))
			ateenvv1alpha.RegisterEnvironmentServiceServer(srv, countingCreates{n: &nOK})
			go srv.Serve(lis)
			defer srv.Stop()
			var stderr bytes.Buffer
			args := append([]string{
				"-plan", plan,
				"-events-dir", filepath.Join(pdir, "events"),
				"-endpoint", "https://" + lis.Addr().String(),
				"-golden", "fail",
			}, flags...)
			runErr := preflightCmd(args, &stderr)
			return nOK.Load(), runErr
		}
		if ok, err := runPreflight(t, "-tls-ca-file", trust, "-tls-server-name", name); ok == 0 {
			t.Fatalf("preflight reached %d RPCs over TLS with -tls-ca-file and -tls-server-name, want >= 1 (err: %v)", ok, err)
		}
		if ok, _ := runPreflight(t); ok != 0 {
			t.Fatalf("preflight reached %d RPCs over TLS without TLS flags, want 0", ok)
		}
	})

	// PW-57: preflight-reap enforces TLS flags on plaintext and https endpoints.
	writeReapCoverage := func(t *testing.T) string {
		t.Helper()
		p := filepath.Join(t.TempDir(), "preflight-coverage.json")
		now := time.Now().UTC()
		cov := &schema.PreflightCoverage{
			SchemaVersion: schema.SchemaVersion,
			RunID:         "ca12-reap",
			StartedAt:     now.Add(-time.Second),
			FinishedAt:    now,
			Domains: []schema.DomainCoverage{
				{
					Name:      "pool-a",
					Nodes:     1,
					NodesSeen: []string{"node-1"},
					Complete:  true,
					Images: []schema.ImageCoverage{
						{
							Image:        "reg/a@" + digest,
							Nodes:        []string{"node-1"},
							Wanted:       1,
							Complete:     true,
							PinnedProbes: map[string]string{"node-1": "p-reap-1"},
						},
					},
				},
			},
		}
		if err := swebench.WritePreflightCoverage(p, cov); err != nil {
			t.Fatal(err)
		}
		return p
	}

	t.Run("preflight-reap with a plaintext endpoint", func(t *testing.T) {
		covPath := writeReapCoverage(t)
		var stdout, stderr bytes.Buffer
		err := preflightReapCmd([]string{
			"-coverage", covPath,
			"-endpoint", "127.0.0.1:1",
			"-tls-ca-file", trust,
		}, &stdout, &stderr)
		if err == nil || !strings.Contains(err.Error(), "https://") {
			t.Fatalf("preflight-reap -tls-ca-file with plaintext -endpoint = %v, want error naming https://", err)
		}
		// 0 pinned probes must still validate TLS flags before returning early.
		zeroCovPath := filepath.Join(t.TempDir(), "zero-cov.json")
		zeroRaw, _ := json.Marshal(schema.PreflightCoverage{
			SchemaVersion: schema.SchemaVersion,
			RunID:         "tls-reap-zero",
			StartedAt:     time.Now().UTC(),
			FinishedAt:    time.Now().UTC(),
		})
		if err := os.WriteFile(zeroCovPath, zeroRaw, 0o644); err != nil {
			t.Fatal(err)
		}
		err = preflightReapCmd([]string{
			"-coverage", zeroCovPath,
			"-endpoint", "127.0.0.1:1",
			"-tls-ca-file", trust,
		}, &stdout, &stderr)
		if err == nil || !strings.Contains(err.Error(), "https://") {
			t.Fatalf("preflight-reap (0 pins) -tls-ca-file with plaintext -endpoint = %v, want error naming https://", err)
		}
	})

	t.Run("preflight-reap over TLS", func(t *testing.T) {
		runReap := func(t *testing.T, flags ...string) (int32, error) {
			t.Helper()
			covPath := writeReapCoverage(t)
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			var nOK atomic.Int32
			srv := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{ca.Server(t, name)}})))
			ateenvv1alpha.RegisterEnvironmentServiceServer(srv, countingCreates{n: &nOK})
			go srv.Serve(lis)
			defer srv.Stop()
			var stdout, stderr bytes.Buffer
			args := append([]string{
				"-coverage", covPath,
				"-endpoint", "https://" + lis.Addr().String(),
				"-delete-rate", "0",
			}, flags...)
			runErr := preflightReapCmd(args, &stdout, &stderr)
			return nOK.Load(), runErr
		}
		if ok, err := runReap(t, "-tls-ca-file", trust, "-tls-server-name", name); ok == 0 || err != nil {
			t.Fatalf("preflight-reap over TLS = (%d, %v), want (>=1, nil)", ok, err)
		}
		if ok, err := runReap(t); ok != 0 || err == nil {
			t.Fatalf("preflight-reap without TLS flags = (%d, %v), want (0, non-nil error)", ok, err)
		}
	})
}
