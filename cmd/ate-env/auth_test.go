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
	"context"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type cliAuthRecorder struct {
	ateenvv1alpha.UnimplementedEnvironmentServiceServer
	ateenvv1alpha.UnimplementedFileSystemServiceServer

	mu   sync.Mutex
	last []string
}

func (r *cliAuthRecorder) record(ctx context.Context) {
	md, _ := metadata.FromIncomingContext(ctx)
	r.mu.Lock()
	r.last = slices.Clone(md.Get("authorization"))
	r.mu.Unlock()
}

func (r *cliAuthRecorder) lastAuth() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.last)
}

func (r *cliAuthRecorder) GetServerInfo(ctx context.Context, _ *ateenvv1alpha.GetServerInfoRequest) (*ateenvv1alpha.GetServerInfoResponse, error) {
	r.record(ctx)
	return &ateenvv1alpha.GetServerInfoResponse{Version: "v-auth-cli"}, nil
}

func (r *cliAuthRecorder) ReadFile(_ *ateenvv1alpha.ReadFileRequest, stream grpc.ServerStreamingServer[ateenvv1alpha.ReadFileResponse]) error {
	r.record(stream.Context())
	return nil
}

// TestCA15CLITokenFileEnv checks CA-15 for the ate-env CLI:
// SUBSTRATE_ENV_AUTH_TOKEN_FILE is the default of --auth-token-file, sends
// the trimmed content of the file (including after the file changes), an
// explicit flag wins over both environment variables, and setting both flags
// or both variables with neither flag fails before dialing.
func TestCA15CLITokenFileEnv(t *testing.T) {
	for _, v := range []string{authTokenEnv, authTokenFileEnv, tlsCAFileEnv, tlsServerNameEnv, tlsClientCertEnv} {
		t.Setenv(v, "")
	}

	rec := &cliAuthRecorder{}
	grpcServer := grpc.NewServer()
	ateenvv1alpha.RegisterEnvironmentServiceServer(grpcServer, rec)
	ateenvv1alpha.RegisterFileSystemServiceServer(grpcServer, rec)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go grpcServer.Serve(lis)
	t.Cleanup(grpcServer.Stop)
	api := lis.Addr().String()

	dir := t.TempDir()
	envFile := filepath.Join(dir, "env-token")
	if err := os.WriteFile(envFile, []byte("  from-env-file \r\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	flagFile := filepath.Join(dir, "flag-token")
	if err := os.WriteFile(flagFile, []byte("  from-flag-file \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	emptyFile := filepath.Join(dir, "empty-token")
	if err := os.WriteFile(emptyFile, []byte(" \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	missingFile := filepath.Join(dir, "missing-token")

	// SUBSTRATE_ENV_AUTH_TOKEN_FILE sends the trimmed file content and is the
	// default of --auth-token-file.
	t.Setenv(authTokenFileEnv, "  "+envFile+"\n")
	if out, err := runCLI(t, "server-info", "--api", api); err != nil || !strings.Contains(out, "version: v-auth-cli") {
		t.Fatalf("server-info with %s = %v\n%s", authTokenFileEnv, err, out)
	}
	if got := rec.lastAuth(); !slices.Equal(got, []string{"Bearer from-env-file"}) {
		t.Fatalf("authorization with %s = %q, want [Bearer from-env-file]", authTokenFileEnv, got)
	}

	// Guest commands inherit --auth-token-file and its environment default.
	if out, err := runCLI(t, "dev1", "--api", api, "read", "/f"); err != nil {
		t.Fatalf("guest read with %s = %v\n%s", authTokenFileEnv, err, out)
	}
	if got := rec.lastAuth(); !slices.Equal(got, []string{"Bearer from-env-file"}) {
		t.Fatalf("guest authorization with %s = %q, want [Bearer from-env-file]", authTokenFileEnv, got)
	}

	// Updating the file sends the new content on the next call, including on a
	// single client built by authFlags.newClient (so long-running commands
	// reload without recreating the client).
	var liveAuth authFlags
	liveCmd := &cobra.Command{Use: "x"}
	liveAuth.register(liveCmd, false)
	liveClient, err := liveAuth.newClient(liveCmd, api)
	if err != nil {
		t.Fatalf("newClient with %s: %v", authTokenFileEnv, err)
	}
	t.Cleanup(func() { liveClient.Close() })
	if _, err := liveClient.ServerInfo(t.Context()); err != nil {
		t.Fatalf("liveClient ServerInfo before rotation: %v", err)
	}
	if got := rec.lastAuth(); !slices.Equal(got, []string{"Bearer from-env-file"}) {
		t.Fatalf("liveClient authorization before rotation = %q, want [Bearer from-env-file]", got)
	}
	if err := os.WriteFile(envFile, []byte("rotated-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := liveClient.ServerInfo(t.Context()); err != nil {
		t.Fatalf("liveClient ServerInfo after rotation: %v", err)
	}
	if got := rec.lastAuth(); !slices.Equal(got, []string{"Bearer rotated-token"}) {
		t.Fatalf("liveClient authorization after rotation = %q, want [Bearer rotated-token]", got)
	}
	if _, err := runCLI(t, "server-info", "--api", api); err != nil {
		t.Fatalf("server-info after token rotation: %v", err)
	}
	if got := rec.lastAuth(); !slices.Equal(got, []string{"Bearer rotated-token"}) {
		t.Fatalf("authorization after rotation = %q, want [Bearer rotated-token]", got)
	}

	// --help never prints the file's secret content.
	helpOut, err := runCLI(t, "server-info", "--help")
	if err != nil {
		t.Fatalf("server-info --help: %v", err)
	}
	if strings.Contains(helpOut, "rotated-token") {
		t.Errorf("--help printed token file contents:\n%s", helpOut)
	}

	// Both env vars set with no flag -> error before dialing (top-level and guest).
	t.Setenv(authTokenEnv, "env-tok")
	for _, args := range [][]string{
		{"server-info", "--api", api},
		{"dev1", "--api", api, "read", "/f"},
	} {
		if _, err := runCLI(t, args...); err == nil || !strings.Contains(err.Error(), authTokenEnv) || !strings.Contains(err.Error(), authTokenFileEnv) {
			t.Errorf("%v with both env vars = %v, want conflict error naming both variables", args, err)
		}
	}

	// Explicit --auth-token wins over both env vars (even when env file is missing).
	t.Setenv(authTokenFileEnv, missingFile)
	if _, err := runCLI(t, "server-info", "--api", api, "--auth-token", "flag-tok"); err != nil {
		t.Fatalf("server-info with explicit --auth-token over both envs: %v", err)
	}
	if got := rec.lastAuth(); !slices.Equal(got, []string{"Bearer flag-tok"}) {
		t.Fatalf("authorization with --auth-token over envs = %q, want [Bearer flag-tok]", got)
	}

	// Explicit --auth-token "" opts out of both env vars and sends no token.
	if _, err := runCLI(t, "server-info", "--api", api, "--auth-token", ""); err != nil {
		t.Fatalf("server-info with explicit --auth-token '': %v", err)
	}
	if got := rec.lastAuth(); len(got) != 0 {
		t.Fatalf("authorization with --auth-token '' = %q, want none", got)
	}

	// Explicit --auth-token-file wins over both env vars, including when it
	// matches the value of SUBSTRATE_ENV_AUTH_TOKEN_FILE.
	t.Setenv(authTokenFileEnv, flagFile)
	for _, args := range [][]string{
		{"server-info", "--api", api, "--auth-token-file", flagFile},
		{"dev1", "--api", api, "--auth-token-file", flagFile, "read", "/f"},
	} {
		if _, err := runCLI(t, args...); err != nil {
			t.Fatalf("%v with explicit --auth-token-file over both envs: %v", args, err)
		}
		if got := rec.lastAuth(); !slices.Equal(got, []string{"Bearer from-flag-file"}) {
			t.Fatalf("%v authorization = %q, want [Bearer from-flag-file]", args, got)
		}
	}

	// Both flags together fail before dialing.
	if _, err := runCLI(t, "server-info", "--api", api, "--auth-token", "x", "--auth-token-file", flagFile); err == nil || !strings.Contains(err.Error(), "cannot be used together") {
		t.Errorf("both flags = %v, want conflict error", err)
	}

	// Missing, empty and invalid files via SUBSTRATE_ENV_AUTH_TOKEN_FILE or
	// --auth-token-file fail before dialing and name both the source and path.
	t.Setenv(authTokenEnv, "")
	t.Setenv(authTokenFileEnv, missingFile)
	if _, err := runCLI(t, "server-info", "--api", api); err == nil || !strings.Contains(err.Error(), missingFile) || !strings.Contains(err.Error(), authTokenFileEnv) {
		t.Errorf("missing %s = %v, want error naming %s and file", authTokenFileEnv, err, authTokenFileEnv)
	}
	t.Setenv(authTokenFileEnv, emptyFile)
	if _, err := runCLI(t, "server-info", "--api", api); err == nil || !strings.Contains(err.Error(), "is empty") || !strings.Contains(err.Error(), authTokenFileEnv) {
		t.Errorf("empty %s = %v, want empty error naming %s", authTokenFileEnv, err, authTokenFileEnv)
	}
	badFile := filepath.Join(dir, "bad-token")
	if err := os.WriteFile(badFile, []byte("bad\ntok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(authTokenFileEnv, "")
	if _, err := runCLI(t, "server-info", "--api", api, "--auth-token-file", badFile); err == nil || !strings.Contains(err.Error(), badFile) || !strings.Contains(err.Error(), "--auth-token-file") {
		t.Errorf("bad --auth-token-file = %v, want error naming --auth-token-file and file", err)
	}

	// DefValue reflects SUBSTRATE_ENV_AUTH_TOKEN_FILE trimmed, and a blank
	// variable sets no default.
	t.Setenv(authTokenFileEnv, "  "+envFile+"\n")
	rootSet := newRootCommand([]string{"server-info"}, nil)
	cmdSet, _, err := rootSet.Find([]string{"server-info"})
	if err != nil {
		t.Fatal(err)
	}
	if got := cmdSet.Flags().Lookup("auth-token-file").DefValue; got != envFile {
		t.Errorf("--auth-token-file default = %q, want %q", got, envFile)
	}
	t.Setenv(authTokenFileEnv, " \n")
	root := newRootCommand([]string{"server-info"}, nil)
	cmd, _, err := root.Find([]string{"server-info"})
	if err != nil {
		t.Fatal(err)
	}
	if got := cmd.Flags().Lookup("auth-token-file").DefValue; got != "" {
		t.Errorf("--auth-token-file default with blank variable = %q, want empty", got)
	}
}
