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
	"crypto/ecdsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"net"
	"path/filepath"
	"strings"
	"testing"

	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/internaltest/testcerts"
	"github.com/agent-substrate/env/internal/routertls"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

// TestCA12CLITLSFlags checks CA-12 for the CLI: with an https:// --api,
// --tls-ca-file, --tls-server-name and --tls-client-cert, or their
// SUBSTRATE_ENV_TLS_* defaults, set the roots, the expected name and the
// client certificate. A TLS flag or variable with a plaintext --api is an
// error that names https://.
func TestCA12CLITLSFlags(t *testing.T) {
	for _, v := range []string{tlsCAFileEnv, tlsServerNameEnv, tlsClientCertEnv} {
		t.Setenv(v, "")
	}
	const name = "ate-env-api.ate-env.svc"
	ca := testcerts.NewAuthority(t, "test-ca")
	dir := t.TempDir()
	cert := ca.Server(t, name)
	var certPEM []byte
	for _, der := range cert.Certificate {
		certPEM = append(certPEM, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...)
	}
	keyDER, err := x509.MarshalECPrivateKey(cert.PrivateKey.(*ecdsa.PrivateKey))
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	// The listener TLS of ate-env-api, here requiring a client certificate
	// signed by ca.
	cfg, err := routertls.ServingConfig(testcerts.WriteFile(t, dir, "tls.crt", certPEM), testcerts.WriteFile(t, dir, "tls.key", keyPEM), t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ClientAuth = tls.RequireAndVerifyClientCert
	cfg.ClientCAs = ca.Pool()
	svc := apiservice.New(nil, "", "")
	svc.Info = apiservice.ServerInfo{Version: "v-tls-cli"}
	grpcServer := grpc.NewServer(grpc.Creds(credentials.NewTLS(cfg)))
	ateenvv1alpha.RegisterEnvironmentServiceServer(grpcServer, svc)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go grpcServer.Serve(lis)
	t.Cleanup(grpcServer.Stop)

	api := "https://" + lis.Addr().String()
	caFile := testcerts.WriteFile(t, dir, "ca.pem", ca.PEM)
	clientCert := testcerts.WriteFile(t, dir, "client.pem", ca.ClientBundle(t, "spiffe://cluster.local/ns/rl/sa/dev"))
	tlsArgs := []string{"--tls-ca-file", caFile, "--tls-server-name", name, "--tls-client-cert", clientCert}

	out, err := runCLI(t, append([]string{"server-info", "--api", api}, tlsArgs...)...)
	if err != nil || !strings.Contains(out, "version: v-tls-cli") {
		t.Fatalf("server-info with the TLS flags = %v\n%s", err, out)
	}
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"no client certificate", []string{"--tls-ca-file", caFile, "--tls-server-name", name}},
		{"no server name", []string{"--tls-ca-file", caFile, "--tls-client-cert", clientCert}},
		{"system roots", []string{"--tls-server-name", name, "--tls-client-cert", clientCert}},
	} {
		if out, err := runCLI(t, append([]string{"server-info", "--api", api}, tc.args...)...); err == nil {
			t.Errorf("server-info with %s succeeded, want an error:\n%s", tc.name, out)
		}
	}
	if _, err := runCLI(t, "server-info", "--api", api, "--tls-ca-file", filepath.Join(dir, "missing.pem")); err == nil || !strings.Contains(err.Error(), "missing.pem") {
		t.Errorf("server-info with a missing --tls-ca-file = %v, want an error that names the file", err)
	}

	// The guest commands take the flags from their parent.
	if _, err := runCLI(t, append([]string{"dev1", "--api", "127.0.0.1:1", "read", "/f"}, tlsArgs...)...); err == nil || !strings.Contains(err.Error(), "https://") {
		t.Errorf("guest command with the TLS flags and a plaintext --api = %v, want an error that names https://", err)
	}
	for _, plain := range []string{"http://" + lis.Addr().String(), lis.Addr().String()} {
		_, err := runCLI(t, "server-info", "--api", plain, "--tls-ca-file", caFile)
		if err == nil || !strings.Contains(err.Error(), "https://") {
			t.Errorf("--tls-ca-file with --api %s = %v, want an error that names https://", plain, err)
		}
	}

	// The variables are the defaults of the flags.
	t.Setenv("SUBSTRATE_ENV_TLS_CA_FILE", caFile)
	t.Setenv("SUBSTRATE_ENV_TLS_SERVER_NAME", name)
	t.Setenv("SUBSTRATE_ENV_TLS_CLIENT_CERT", clientCert)
	if out, err := runCLI(t, "server-info", "--api", api); err != nil || !strings.Contains(out, "version: v-tls-cli") {
		t.Errorf("server-info with the SUBSTRATE_ENV_TLS_* variables = %v\n%s", err, out)
	}
	if out, err := runCLI(t, "server-info", "--api", api, "--tls-server-name", "other.example"); err == nil {
		t.Errorf("--tls-server-name over $SUBSTRATE_ENV_TLS_SERVER_NAME: the call succeeded, want a name mismatch:\n%s", out)
	}
	t.Setenv("SUBSTRATE_ENV_API", "")
	_, err = runCLI(t, "server-info")
	if err == nil || !strings.Contains(err.Error(), "https://") || !strings.Contains(err.Error(), "SUBSTRATE_ENV_TLS_CA_FILE") {
		t.Errorf("SUBSTRATE_ENV_TLS_* with the default --api = %v, want an error that names https:// and the variables", err)
	}

	// Surrounding whitespace is dropped, as in the Python client, thus a
	// blank variable sets nothing.
	t.Setenv("SUBSTRATE_ENV_TLS_SERVER_NAME", " \n")
	root := newRootCommand([]string{"server-info"}, nil)
	cmd, _, err := root.Find([]string{"server-info"})
	if err != nil {
		t.Fatal(err)
	}
	if got := cmd.Flags().Lookup("tls-server-name").DefValue; got != "" {
		t.Errorf("--tls-server-name default with a blank variable = %q, want empty", got)
	}
}
