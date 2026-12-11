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
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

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

// countingEnsures counts the EnsureImageTemplate calls and refuses them.
type countingEnsures struct {
	ateenvv1alpha.UnimplementedEnvironmentServiceServer
	n *atomic.Int32
}

func (c countingEnsures) EnsureImageTemplate(context.Context, *ateenvv1alpha.EnsureImageTemplateRequest) (*ateenvv1alpha.ImageStatus, error) {
	c.n.Add(1)
	return nil, status.Error(codes.InvalidArgument, "refused by the test")
}

// TestCA12BenchPrewarmTLSFlags checks CA-12 for bench prewarm: with an
// https:// -endpoint, -tls-ca-file and -tls-server-name set the roots and
// the name the client of ate-env-api verifies. EnsureImageTemplate reaches
// a gRPC server over TLS with both flags, and no call reaches it without
// the flags (system roots), with another CA, or without the name (the
// client then checks the endpoint's host). The flags with a plaintext
// -endpoint are an error that names them and https://, and a missing
// bundle is an error, before any dial.
func TestCA12BenchPrewarmTLSFlags(t *testing.T) {
	const name = "ate-env-api.ate-env.svc"
	ca := testcerts.NewAuthority(t, "test servicedns")
	other := testcerts.NewAuthority(t, "another CA")
	dir := t.TempDir()
	trust := testcerts.WriteFile(t, dir, "ca.pem", ca.PEM)
	otherTrust := testcerts.WriteFile(t, dir, "other.pem", other.PEM)
	dataset := filepath.Join(dir, "dataset.jsonl")
	row := `{"instance_id":"t1","image":"us-docker.pkg.dev/proj/swe/aaaa@sha256:` + strings.Repeat("aaaa", 16) + `","patch":"diff","eval_script":"pytest","fail_to_pass":["t1"],"log_parser":"parse_log_pytest"}` + "\n"
	if err := os.WriteFile(dataset, []byte(row), 0o644); err != nil {
		t.Fatal(err)
	}

	// prewarm runs bench prewarm against a gRPC server over TLS with a
	// certificate for name, with -endpoint built by endpoint from its
	// address. It returns how many EnsureImageTemplate calls reached the
	// server, which needs a completed handshake, how many connections it
	// accepted, and the exit code and output.
	prewarm := func(t *testing.T, endpoint func(addr string) string, flags ...string) (ok, accepted int32, code int, out string) {
		t.Helper()
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		var nOK, nAccepted atomic.Int32
		srv := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{ca.Server(t, name)}})))
		ateenvv1alpha.RegisterEnvironmentServiceServer(srv, countingEnsures{n: &nOK})
		go srv.Serve(countingListener{lis, &nAccepted})
		defer srv.Stop()
		args := append([]string{
			"prewarm", "-endpoint", endpoint(lis.Addr().String()),
			"-dataset", dataset, "-images", "1", "-golden-wait=false", "-timeout", "5s",
		}, flags...)
		var stdout, stderr bytes.Buffer
		code = execute(args, &stdout, &stderr)
		return nOK.Load(), nAccepted.Load(), code, stdout.String() + stderr.String()
	}
	https := func(addr string) string { return "https://" + addr }

	if ok, _, _, out := prewarm(t, https, "-tls-ca-file", trust, "-tls-server-name", name); ok == 0 {
		t.Fatalf("no EnsureImageTemplate over TLS with -tls-ca-file and -tls-server-name:\n%s", out)
	}
	for _, tc := range []struct {
		name  string
		flags []string
	}{
		{"system roots", nil},
		{"system roots with the name", []string{"-tls-server-name", name}},
		{"another CA", []string{"-tls-ca-file", otherTrust, "-tls-server-name", name}},
		{"no server name", []string{"-tls-ca-file", trust}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if ok, _, code, out := prewarm(t, https, tc.flags...); ok != 0 || code == 0 {
				t.Fatalf("prewarm reached %d EnsureImageTemplate calls (exit %d), want 0 and a failure:\n%s", ok, code, out)
			}
		})
	}
	for _, tc := range []struct {
		name     string
		endpoint func(string) string
		flags    []string
		want     string
	}{
		{"http://", func(a string) string { return "http://" + a }, []string{"-tls-ca-file", trust}, "-tls-server-name need an https:// -endpoint"},
		{"host:port", func(a string) string { return a }, []string{"-tls-server-name", name}, "-tls-server-name need an https:// -endpoint"},
		{"missing bundle", https, []string{"-tls-ca-file", filepath.Join(dir, "missing.pem")}, "-tls-ca-file:"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, accepted, code, out := prewarm(t, tc.endpoint, tc.flags...)
			if code == 0 || !strings.Contains(out, tc.want) {
				t.Fatalf("prewarm exit %d, want a failure containing %q:\n%s", code, tc.want, out)
			}
			if tc.name == "missing bundle" && !strings.Contains(out, "missing.pem") {
				t.Fatalf("missing bundle error should name path:\n%s", out)
			}
			if accepted != 0 {
				t.Fatalf("the listener accepted %d connection(s), want 0", accepted)
			}
		})
	}
	t.Run("tls flags checked before dataset load", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		missingCA := filepath.Join(dir, "missing.pem")
		code := execute([]string{
			"prewarm", "-endpoint", "https://127.0.0.1:1",
			"-dataset", filepath.Join(dir, "no-such-dataset.jsonl"),
			"-tls-ca-file", missingCA,
		}, &stdout, &stderr)
		out := stdout.String() + stderr.String()
		if code == 0 || !strings.Contains(out, "-tls-ca-file:") || !strings.Contains(out, "missing.pem") {
			t.Fatalf("prewarm exit %d, want -tls-ca-file error before dataset load:\n%s", code, out)
		}
	})
}
