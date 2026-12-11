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
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// recordingEnsures records the authorization header of each
// EnsureImageTemplate call, runs onCall after the first one, and either
// refuses the call or (when pollAuth is non-nil) returns a pending golden so
// GetImageStatus polls run and have their authorization headers recorded too.
type recordingEnsures struct {
	ateenvv1alpha.UnimplementedEnvironmentServiceServer
	mu       *sync.Mutex
	auth     *[]string
	pollAuth *[]string
	onCall   func()
}

func (r recordingEnsures) EnsureImageTemplate(ctx context.Context, req *ateenvv1alpha.EnsureImageTemplateRequest) (*ateenvv1alpha.ImageStatus, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	r.mu.Lock()
	*r.auth = append(*r.auth, strings.Join(md.Get("authorization"), ","))
	first := len(*r.auth) == 1
	r.mu.Unlock()
	if first && r.onCall != nil {
		r.onCall()
	}
	if r.pollAuth != nil {
		return &ateenvv1alpha.ImageStatus{
			RootfsImage:    req.GetRootfsImage(),
			Template:       &ateenvv1alpha.Template{Name: "derived-1", Atespace: req.GetAtespace()},
			TemplateExists: true,
			Golden:         ateenvv1alpha.GoldenSnapshotState_GOLDEN_SNAPSHOT_STATE_PENDING,
		}, nil
	}
	return nil, status.Error(codes.InvalidArgument, "refused by the test")
}

func (r recordingEnsures) GetImageStatus(ctx context.Context, req *ateenvv1alpha.GetImageStatusRequest) (*ateenvv1alpha.ImageStatus, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	r.mu.Lock()
	if r.pollAuth != nil {
		*r.pollAuth = append(*r.pollAuth, strings.Join(md.Get("authorization"), ","))
	}
	r.mu.Unlock()
	return &ateenvv1alpha.ImageStatus{
		RootfsImage:    req.GetRootfsImage(),
		Template:       &ateenvv1alpha.Template{Name: "derived-1", Atespace: req.GetAtespace()},
		TemplateExists: true,
		Golden:         ateenvv1alpha.GoldenSnapshotState_GOLDEN_SNAPSHOT_STATE_READY,
		GoldenTag:      "golden-1",
	}, nil
}

// replaceFile replaces path with content through a rename, as a kubelet
// does for a projected token.
func replaceFile(t *testing.T, path, content string) {
	t.Helper()
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(content), 0o600); err != nil {
		t.Error(err)
		return
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Error(err)
	}
}

// TestCA15BenchPrewarmTokenFile checks CA-15 for bench prewarm:
// -auth-token-file sends the trimmed content of the file as the bearer
// token and the new content after the file is replaced.
// $SUBSTRATE_ENV_AUTH_TOKEN_FILE is the default of -auth-token-file, and an
// explicit -auth-token-file or -token wins over it. -token with
// -auth-token-file, an empty -auth-token-file and a missing file are errors
// before the dataset is read and before any dial.
func TestCA15BenchPrewarmTokenFile(t *testing.T) {
	dir := t.TempDir()
	dataset := filepath.Join(dir, "dataset.jsonl")
	var rows string
	for _, digest := range []string{"aaaa", "bbbb"} {
		rows += `{"instance_id":"` + digest + `","image":"us-docker.pkg.dev/proj/swe/` + digest + `@sha256:` + strings.Repeat(digest, 16) + `","patch":"diff","eval_script":"pytest","fail_to_pass":["t1"],"log_parser":"parse_log_pytest"}` + "\n"
	}
	if err := os.WriteFile(dataset, []byte(rows), 0o644); err != nil {
		t.Fatal(err)
	}
	write := func(name, content string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}

	// prewarm runs bench prewarm over two images against a plaintext gRPC
	// server and runs onFirst after the first EnsureImageTemplate. It
	// returns the authorization header of each call, how many connections
	// the server accepted, and the exit code and output.
	prewarm := func(t *testing.T, onFirst func(), flags ...string) (auth []string, accepted int32, code int, out string) {
		t.Helper()
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		var mu sync.Mutex
		var nAccepted atomic.Int32
		srv := grpc.NewServer()
		ateenvv1alpha.RegisterEnvironmentServiceServer(srv, recordingEnsures{mu: &mu, auth: &auth, onCall: onFirst})
		go srv.Serve(countingListener{lis, &nAccepted})
		args := append([]string{
			"prewarm", "-endpoint", lis.Addr().String(),
			"-dataset", dataset, "-images", "2", "-golden-wait=false", "-timeout", "5s",
		}, flags...)
		var stdout, stderr bytes.Buffer
		code = execute(args, &stdout, &stderr)
		srv.Stop()
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(auth), nAccepted.Load(), code, stdout.String() + stderr.String()
	}

	t.Run("file token and rotation", func(t *testing.T) {
		t.Setenv(authTokenFileEnv, "")
		f := write("rotating", "  tok-1\n")
		auth, _, _, out := prewarm(t, func() { replaceFile(t, f, "tok-2-rotated\n") }, "-auth-token-file", f)
		if want := []string{"Bearer tok-1", "Bearer tok-2-rotated"}; !slices.Equal(auth, want) {
			t.Fatalf("authorization = %q, want %q:\n%s", auth, want, out)
		}
	})
	envFile := write("env", "env-tok\n")
	flagFile := write("flag", "flag-tok\n")
	for _, tc := range []struct {
		name  string
		env   string
		flags []string
		want  string
	}{
		{"no token", "", nil, ""},
		{"env default", " " + envFile + "\n", nil, "Bearer env-tok"},
		{"blank env", " \n", nil, ""},
		{"explicit empty token wins", envFile, []string{"-token", ""}, ""},
		{"explicit file wins", envFile, []string{"-auth-token-file", flagFile}, "Bearer flag-tok"},
		{"explicit token wins", envFile, []string{"-token", "lit-tok"}, "Bearer lit-tok"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(authTokenFileEnv, tc.env)
			auth, _, _, out := prewarm(t, nil, tc.flags...)
			if want := []string{tc.want, tc.want}; !slices.Equal(auth, want) {
				t.Fatalf("authorization = %q, want %q:\n%s", auth, want, out)
			}
		})
	}
	for _, tc := range []struct {
		name  string
		env   string
		flags []string
		want  string
	}{
		{"token and file", "", []string{"-token", "lit-tok", "-auth-token-file", flagFile}, "-token and -auth-token-file cannot be used together"},
		{"token and file with env", envFile, []string{"-auth-token-file", flagFile, "-token", "lit-tok"}, "-token and -auth-token-file cannot be used together"},
		{"empty file flag", envFile, []string{"-auth-token-file", ""}, "-auth-token-file must not be empty"},
		{"missing file", envFile, []string{"-auth-token-file", filepath.Join(dir, "missing")}, "-auth-token-file: env: reading auth token file \"" + filepath.Join(dir, "missing")},
		{"token and file before the dataset", "", []string{"-token", "lit-tok", "-auth-token-file", flagFile, "-dataset", filepath.Join(dir, "no-dataset")}, "-token and -auth-token-file cannot be used together"},
		{"missing file before the dataset", "", []string{"-auth-token-file", filepath.Join(dir, "missing"), "-dataset", filepath.Join(dir, "no-dataset")}, "-auth-token-file: env: reading auth token file"},
		{"missing env file", filepath.Join(dir, "missing"), nil, authTokenFileEnv + ": env: reading auth token file \"" + filepath.Join(dir, "missing")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(authTokenFileEnv, tc.env)
			auth, accepted, code, out := prewarm(t, nil, tc.flags...)
			if code == 0 || !strings.Contains(out, tc.want) {
				t.Fatalf("prewarm exit %d, want a failure containing %q:\n%s", code, tc.want, out)
			}
			if accepted != 0 || len(auth) != 0 {
				t.Fatalf("the server accepted %d connection(s) and %d call(s), want 0", accepted, len(auth))
			}
		})
	}
	t.Run("golden poll carries token and rotation", func(t *testing.T) {
		t.Setenv(authTokenFileEnv, "")
		f := write("poll-rotating", "tok-ensure\n")
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		var mu sync.Mutex
		var ensureAuth, pollAuth []string
		srv := grpc.NewServer()
		ateenvv1alpha.RegisterEnvironmentServiceServer(srv, recordingEnsures{
			mu:       &mu,
			auth:     &ensureAuth,
			pollAuth: &pollAuth,
			onCall:   func() { replaceFile(t, f, "tok-poll\n") },
		})
		go srv.Serve(lis)
		var stdout, stderr bytes.Buffer
		code := execute([]string{
			"prewarm", "-endpoint", lis.Addr().String(),
			"-dataset", dataset, "-images", "1",
			"-golden-wait=true", "-golden-poll", "10ms", "-timeout", "5s",
			"-auth-token-file", f,
		}, &stdout, &stderr)
		srv.Stop()
		out := stdout.String() + stderr.String()
		if code != 0 {
			t.Fatalf("prewarm exit %d, want 0:\n%s", code, out)
		}
		mu.Lock()
		defer mu.Unlock()
		if want := []string{"Bearer tok-ensure"}; !slices.Equal(ensureAuth, want) {
			t.Fatalf("EnsureImageTemplate authorization = %q, want %q:\n%s", ensureAuth, want, out)
		}
		if want := []string{"Bearer tok-poll"}; !slices.Equal(pollAuth, want) {
			t.Fatalf("GetImageStatus authorization = %q, want %q:\n%s", pollAuth, want, out)
		}
	})
}
