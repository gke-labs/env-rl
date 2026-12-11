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

package env_test

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/agent-substrate/env/clients/go"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

// authRecorder serves unary, server-streaming and client-streaming RPCs and
// records the authorization headers each call carried.
type authRecorder struct {
	ateenvv1alpha.UnimplementedEnvironmentServiceServer
	ateenvv1alpha.UnimplementedFileSystemServiceServer

	mu      sync.Mutex
	headers map[string][][]string
}

func newAuthRecorder() *authRecorder {
	return &authRecorder{headers: map[string][][]string{}}
}

func (r *authRecorder) record(ctx context.Context, method string) {
	md, _ := metadata.FromIncomingContext(ctx)
	vals := slices.Clone(md.Get("authorization"))
	r.mu.Lock()
	r.headers[method] = append(r.headers[method], vals)
	r.mu.Unlock()
}

func (r *authRecorder) reset() {
	r.mu.Lock()
	clear(r.headers)
	r.mu.Unlock()
}

func (r *authRecorder) all(method string) [][]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([][]string, len(r.headers[method]))
	for i, vals := range r.headers[method] {
		out[i] = slices.Clone(vals)
	}
	return out
}

func (r *authRecorder) last(method string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	calls := r.headers[method]
	if len(calls) == 0 {
		return nil
	}
	return calls[len(calls)-1]
}

func (r *authRecorder) GetServerInfo(ctx context.Context, _ *ateenvv1alpha.GetServerInfoRequest) (*ateenvv1alpha.GetServerInfoResponse, error) {
	r.record(ctx, "GetServerInfo")
	return &ateenvv1alpha.GetServerInfoResponse{Version: "v-auth-test"}, nil
}

func (r *authRecorder) ReadFile(_ *ateenvv1alpha.ReadFileRequest, stream grpc.ServerStreamingServer[ateenvv1alpha.ReadFileResponse]) error {
	r.record(stream.Context(), "ReadFile")
	return stream.Send(&ateenvv1alpha.ReadFileResponse{Chunk: []byte("ok")})
}

func (r *authRecorder) WriteFile(stream grpc.ClientStreamingServer[ateenvv1alpha.WriteFileRequest, ateenvv1alpha.WriteFileResponse]) error {
	r.record(stream.Context(), "WriteFile")
	for {
		_, err := stream.Recv()
		if err == io.EOF {
			return stream.SendAndClose(&ateenvv1alpha.WriteFileResponse{BytesWritten: 2})
		}
		if err != nil {
			return err
		}
	}
}

func serveAuthRecorder(t *testing.T) (string, *authRecorder) {
	t.Helper()
	rec := newAuthRecorder()
	srv := grpc.NewServer()
	ateenvv1alpha.RegisterEnvironmentServiceServer(srv, rec)
	ateenvv1alpha.RegisterFileSystemServiceServer(srv, rec)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	return lis.Addr().String(), rec
}

func writeReplaceAtomic(path, content string) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(content), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func replaceFileAtomic(t *testing.T, path, content string) {
	t.Helper()
	if err := writeReplaceAtomic(path, content); err != nil {
		t.Fatal(err)
	}
}

// TestCA15GoClientTokenFileReload checks CA-15 for ClientOptions.AuthTokenFile:
// the client sends the trimmed content of the file as a bearer token on unary
// and streaming RPCs (both on its own connections and on a caller-supplied
// GRPCConn), caches it while stat is unchanged, reloads on mtime, size,
// atomic replacement and symlink rotation, and fails loudly if the file
// disappears or becomes empty.
func TestCA15GoClientTokenFileReload(t *testing.T) {
	addr, rec := serveAuthRecorder(t)

	for _, tc := range []struct {
		name        string
		callerConn  bool
		connections int
	}{
		{name: "own connection", connections: 1},
		{name: "connection pool", connections: 2},
		{name: "caller connection", callerConn: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			tokFile := filepath.Join(dir, "token")
			if err := os.WriteFile(tokFile, []byte("  tok-1 \r\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			opts := env.ClientOptions{AuthTokenFile: tokFile}
			if tc.callerConn {
				conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { conn.Close() })
				opts.GRPCConn = conn
			} else {
				opts.Endpoint = addr
				opts.Connections = tc.connections
			}
			client, err := env.NewClient(opts)
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			t.Cleanup(func() { client.Close() })

			checkToken := func(t *testing.T, want string) {
				t.Helper()
				if _, err := client.ServerInfo(t.Context()); err != nil {
					t.Fatalf("ServerInfo: %v", err)
				}
				if got := rec.last("GetServerInfo"); !slices.Equal(got, []string{"Bearer " + want}) {
					t.Fatalf("GetServerInfo authorization = %q, want [Bearer %s]", got, want)
				}
				sb := client.Env(env.DefaultAtespace, "dev1")
				if err := sb.WriteFile(t.Context(), "/a", strings.NewReader("hi"), 0o644); err != nil {
					t.Fatalf("WriteFile: %v", err)
				}
				if got := rec.last("WriteFile"); !slices.Equal(got, []string{"Bearer " + want}) {
					t.Fatalf("WriteFile authorization = %q, want [Bearer %s]", got, want)
				}
				rc, err := sb.ReadFile(t.Context(), "/a")
				if err != nil {
					t.Fatalf("ReadFile: %v", err)
				}
				_, _ = io.ReadAll(rc)
				rc.Close()
				if got := rec.last("ReadFile"); !slices.Equal(got, []string{"Bearer " + want}) {
					t.Fatalf("ReadFile authorization = %q, want [Bearer %s]", got, want)
				}
			}

			// Initial trimmed token on unary, client-streaming and server-streaming calls.
			checkToken(t, "tok-1")

			// Size-only change (preserving mtime) reloads the token.
			origFI, err := os.Stat(tokFile)
			if err != nil {
				t.Fatal(err)
			}
			origMtime := origFI.ModTime()
			if err := os.WriteFile(tokFile, []byte("tok-two\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chtimes(tokFile, origMtime, origMtime); err != nil {
				t.Fatal(err)
			}
			checkToken(t, "tok-two")

			// An in-place rewrite with the same size and modification time keeps the
			// cached token: the stat decides whether to read the file again.
			fi, err := os.Stat(tokFile)
			if err != nil {
				t.Fatal(err)
			}
			mtime := fi.ModTime()
			if err := os.WriteFile(tokFile, []byte("tok-tw2\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chtimes(tokFile, mtime, mtime); err != nil {
				t.Fatal(err)
			}
			checkToken(t, "tok-two")

			// A new modification time reloads it.
			later := mtime.Add(time.Second)
			if err := os.Chtimes(tokFile, later, later); err != nil {
				t.Fatal(err)
			}
			checkToken(t, "tok-tw2")

			// Atomic replacement with the same size and mtime (new inode) reloads it.
			replaceFileAtomic(t, tokFile, "tok-tw3\n")
			if err := os.Chtimes(tokFile, later, later); err != nil {
				t.Fatal(err)
			}
			checkToken(t, "tok-tw3")

			// Missing file directly after a live cached call fails locally without
			// sending the cached token or reaching the server.
			rec.reset()
			if err := os.Remove(tokFile); err != nil {
				t.Fatal(err)
			}
			if _, err := client.ServerInfo(t.Context()); err == nil || !strings.Contains(err.Error(), tokFile) {
				t.Fatalf("ServerInfo with removed token file = %v, want error naming %s", err, tokFile)
			}
			if calls := rec.all("GetServerInfo"); len(calls) != 0 {
				t.Fatalf("removed token file reached server with %d call(s): %q", len(calls), calls)
			}

			// Restore and call to repopulate the cache before testing an empty file.
			if err := os.WriteFile(tokFile, []byte("tok-mid\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			checkToken(t, "tok-mid")

			// Empty file after a live cached call fails locally without reaching the server.
			rec.reset()
			if err := os.WriteFile(tokFile, []byte("  \n"), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := client.ServerInfo(t.Context()); err == nil || !strings.Contains(err.Error(), "is empty") {
				t.Fatalf("ServerInfo with emptied token file = %v, want empty error", err)
			}
			if calls := rec.all("GetServerInfo"); len(calls) != 0 {
				t.Fatalf("emptied token file reached server with %d call(s): %q", len(calls), calls)
			}

			// Control character in reloaded file fails locally without reaching the server.
			if err := os.WriteFile(tokFile, []byte("tok-ok\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			checkToken(t, "tok-ok")
			rec.reset()
			if err := os.WriteFile(tokFile, []byte("bad\ntok\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := client.ServerInfo(t.Context()); err == nil || !strings.Contains(err.Error(), tokFile) || strings.Contains(err.Error(), "bad") {
				t.Fatalf("ServerInfo with control char in token file = %v, want error naming %s without secret", err, tokFile)
			}
			if calls := rec.all("GetServerInfo"); len(calls) != 0 {
				t.Fatalf("invalid reloaded token file reached server with %d call(s): %q", len(calls), calls)
			}

			// Restoring the file makes subsequent calls succeed with the new token.
			if err := os.WriteFile(tokFile, []byte("tok-back\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			checkToken(t, "tok-back")

			if tc.callerConn {
				// Pre-existing authorization on ctx is kept as-is and not doubled.
				ctx := metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer custom")
				if _, err := client.ServerInfo(ctx); err != nil {
					t.Fatalf("ServerInfo with explicit ctx authorization: %v", err)
				}
				if got := rec.last("GetServerInfo"); !slices.Equal(got, []string{"Bearer custom"}) {
					t.Fatalf("explicit ctx authorization = %q, want [Bearer custom]", got)
				}
			}
		})
	}

	// Kubelet projected ServiceAccount token rotation: token -> ..data/token
	// where ..data swaps atomically between timestamped directories.
	t.Run("kubelet symlink swap", func(t *testing.T) {
		dir := t.TempDir()
		v1 := filepath.Join(dir, "..2026_1")
		v2 := filepath.Join(dir, "..2026_2")
		if err := os.MkdirAll(v1, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(v2, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(v1, "token"), []byte("jwt-v1\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(v2, "token"), []byte("jwt-v2\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		// Match mtime and size across both versions so only the inode differs.
		ts := time.Now().Truncate(time.Second)
		if err := os.Chtimes(filepath.Join(v1, "token"), ts, ts); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(filepath.Join(v2, "token"), ts, ts); err != nil {
			t.Fatal(err)
		}

		dataLink := filepath.Join(dir, "..data")
		if err := os.Symlink(v1, dataLink); err != nil {
			t.Fatal(err)
		}
		tokPath := filepath.Join(dir, "token")
		if err := os.Symlink(filepath.Join("..data", "token"), tokPath); err != nil {
			t.Fatal(err)
		}

		client, err := env.NewClient(env.ClientOptions{Endpoint: addr, AuthTokenFile: tokPath})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		t.Cleanup(func() { client.Close() })

		if _, err := client.ServerInfo(t.Context()); err != nil {
			t.Fatalf("ServerInfo v1: %v", err)
		}
		if got := rec.last("GetServerInfo"); !slices.Equal(got, []string{"Bearer jwt-v1"}) {
			t.Fatalf("v1 authorization = %q, want [Bearer jwt-v1]", got)
		}

		tmpLink := filepath.Join(dir, "..data_tmp")
		if err := os.Symlink(v2, tmpLink); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(tmpLink, dataLink); err != nil {
			t.Fatal(err)
		}
		if _, err := client.ServerInfo(t.Context()); err != nil {
			t.Fatalf("ServerInfo v2: %v", err)
		}
		if got := rec.last("GetServerInfo"); !slices.Equal(got, []string{"Bearer jwt-v2"}) {
			t.Fatalf("v2 authorization = %q, want [Bearer jwt-v2]", got)
		}
	})

	// Concurrent RPCs while the token file rotates stay race-free and always
	// send a valid token.
	t.Run("concurrent rotation", func(t *testing.T) {
		dir := t.TempDir()
		tokFile := filepath.Join(dir, "token")
		if err := os.WriteFile(tokFile, []byte("rot-0\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		client, err := env.NewClient(env.ClientOptions{Endpoint: addr, AuthTokenFile: tokFile, Connections: 2})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		t.Cleanup(func() { client.Close() })

		rec.reset()
		validTokens := map[string]bool{"Bearer rot-0": true}
		for i := 1; i <= 10; i++ {
			validTokens["Bearer rot-"+strings.Repeat("x", i)] = true
		}

		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 1; i <= 10; i++ {
				if err := writeReplaceAtomic(tokFile, "rot-"+strings.Repeat("x", i)+"\n"); err != nil {
					t.Errorf("rotating token file: %v", err)
					return
				}
			}
		}()
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 10 {
					if _, err := client.ServerInfo(t.Context()); err != nil {
						t.Errorf("concurrent ServerInfo: %v", err)
						return
					}
				}
			}()
		}
		wg.Wait()
		calls := rec.all("GetServerInfo")
		if len(calls) != 40 {
			t.Fatalf("recorded %d GetServerInfo calls, want 40", len(calls))
		}
		for _, vals := range calls {
			if len(vals) != 1 || !validTokens[vals[0]] {
				t.Errorf("unexpected authorization header during rotation: %q", vals)
			}
		}
	})
}

// TestCA15TokenAndFileConflict checks CA-15 construction errors for Go:
// setting both AuthToken and AuthTokenFile is an error at construction, and
// a missing or empty AuthTokenFile fails NewClient.
func TestCA15TokenAndFileConflict(t *testing.T) {
	dir := t.TempDir()
	tokFile := filepath.Join(dir, "token")
	if err := os.WriteFile(tokFile, []byte("tok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	emptyFile := filepath.Join(dir, "empty")
	if err := os.WriteFile(emptyFile, []byte(" \t\r\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	missingFile := filepath.Join(dir, "missing")

	if _, err := env.NewClient(env.ClientOptions{
		Endpoint:      "127.0.0.1:7777",
		AuthToken:     "tok",
		AuthTokenFile: tokFile,
	}); err == nil || !strings.Contains(err.Error(), "AuthToken") || !strings.Contains(err.Error(), "AuthTokenFile") {
		t.Errorf("NewClient with AuthToken and AuthTokenFile = %v, want conflict error", err)
	}

	// Conflict is reported even when AuthTokenFile does not exist.
	if _, err := env.NewClient(env.ClientOptions{
		Endpoint:      "127.0.0.1:7777",
		AuthToken:     "tok",
		AuthTokenFile: missingFile,
	}); err == nil || !strings.Contains(err.Error(), "cannot be set together") {
		t.Errorf("NewClient with AuthToken and missing AuthTokenFile = %v, want conflict error", err)
	}

	conn, err := grpc.NewClient("127.0.0.1:7777", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	if _, err := env.NewClient(env.ClientOptions{
		GRPCConn:      conn,
		AuthToken:     "tok",
		AuthTokenFile: tokFile,
	}); err == nil || !strings.Contains(err.Error(), "cannot be set together") {
		t.Errorf("NewClient with GRPCConn, AuthToken and AuthTokenFile = %v, want conflict error", err)
	}

	if _, err := env.NewClient(env.ClientOptions{
		Endpoint:      "127.0.0.1:7777",
		AuthTokenFile: missingFile,
	}); err == nil || !strings.Contains(err.Error(), missingFile) {
		t.Errorf("NewClient with missing AuthTokenFile = %v, want error naming file", err)
	}

	if _, err := env.NewClient(env.ClientOptions{
		Endpoint:      "127.0.0.1:7777",
		AuthTokenFile: emptyFile,
	}); err == nil || !strings.Contains(err.Error(), emptyFile) || !strings.Contains(err.Error(), "is empty") {
		t.Errorf("NewClient with empty AuthTokenFile = %v, want empty error naming file", err)
	}

	for name, content := range map[string][]byte{
		"newline":      []byte("a\nb\n"),
		"cr":           []byte("a\rb\n"),
		"nul":          []byte("a\x00b\n"),
		"utf8-bom":     []byte("\xef\xbb\xbftok\n"),
		"non-ascii":    []byte("tok\xc3\xa9\n"),
		"invalid-utf8": {0xff, 0xfe},
	} {
		badFile := filepath.Join(dir, "bad-"+name)
		if err := os.WriteFile(badFile, content, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := env.NewClient(env.ClientOptions{
			Endpoint:      "127.0.0.1:7777",
			AuthTokenFile: badFile,
		}); err == nil || !strings.Contains(err.Error(), badFile) || !strings.Contains(err.Error(), "control or non-ASCII") {
			t.Errorf("NewClient with %s AuthTokenFile = %v, want control/non-ASCII error naming %s", name, err, badFile)
		}
	}
}
