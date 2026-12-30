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

package filesystem

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func setupTestFileSystemServer(t *testing.T, configs ...Config) (ateenvv1alpha.FileSystemServiceClient, func()) {
	t.Helper()

	cfg := Config{
		RootDirectory:  "/", // unconfined for generic tests
		ReadBufferSize: 4 * 1024,
	}
	if len(configs) > 0 {
		cfg = configs[0]
	}

	lis := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	svc := NewService(cfg)
	ateenvv1alpha.RegisterFileSystemServiceServer(server, svc)

	go func() {
		_ = server.Serve(lis)
	}()

	conn, err := grpc.NewClient("passthrough://bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return lis.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("failed to dial bufnet: %v", err)
	}

	client := ateenvv1alpha.NewFileSystemServiceClient(conn)

	cleanup := func() {
		conn.Close()
		server.Stop()
		lis.Close()
	}

	return client, cleanup
}

func readFileAllForTest(t *testing.T, client ateenvv1alpha.FileSystemServiceClient, req *ateenvv1alpha.ReadFileRequest) ([]byte, error) {
	t.Helper()
	stream, err := client.ReadFile(context.Background(), req)
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return buf.Bytes(), nil
		}
		if err != nil {
			return nil, err
		}
		buf.Write(msg.GetChunk())
	}
}

func writeFileForTest(t *testing.T, client ateenvv1alpha.FileSystemServiceClient, req *ateenvv1alpha.WriteFileRequest) error {
	t.Helper()
	stream, err := client.WriteFile(context.Background())
	if err != nil {
		return err
	}
	_ = stream.Send(req)
	_, err = stream.CloseAndRecv()
	return err
}

func TestWriteAndReadFileSmall(t *testing.T) {
	tempDir := t.TempDir()
	client, cleanup := setupTestFileSystemServer(t, Config{RootDirectory: tempDir, ReadBufferSize: 4 * 1024})
	defer cleanup()

	ctx := context.Background()
	targetPath := filepath.Join(tempDir, "small.txt")
	testData := []byte("Hello, Substrate streaming filesystem!")

	// 1. Write file via client stream
	writeStream, err := client.WriteFile(ctx)
	if err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	err = writeStream.Send(&ateenvv1alpha.WriteFileRequest{
		Path:  targetPath,
		Chunk: testData,
		Mode:  0644,
	})
	if err != nil {
		t.Fatalf("failed to send chunk: %v", err)
	}

	writeRes, err := writeStream.CloseAndRecv()
	if err != nil {
		t.Fatalf("WriteFile CloseAndRecv failed: %v", err)
	}

	if writeRes.BytesWritten != int64(len(testData)) {
		t.Fatalf("expected %d bytes written, got %d", len(testData), writeRes.BytesWritten)
	}

	// 2. Read file via server stream
	readStream, err := client.ReadFile(ctx, &ateenvv1alpha.ReadFileRequest{
		Path: targetPath,
	})
	if err != nil {
		t.Fatalf("ReadFile failed: %v", err)
	}

	var readBuffer bytes.Buffer
	for {
		chunk, err := readStream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("ReadFile recv error: %v", err)
		}
		readBuffer.Write(chunk.Chunk)
	}

	if !bytes.Equal(readBuffer.Bytes(), testData) {
		t.Fatalf("read content mismatch: expected %q, got %q", string(testData), readBuffer.String())
	}
}

func TestWriteAndReadFileMultiChunk(t *testing.T) {
	tempDir := t.TempDir()
	client, cleanup := setupTestFileSystemServer(t, Config{RootDirectory: tempDir, ReadBufferSize: 4 * 1024})
	defer cleanup()

	ctx := context.Background()
	targetPath := filepath.Join(tempDir, "nested", "sub", "large_binary.bin")

	// Generate 128 KB of random data (spanning multiple 4KB chunks)
	dataSize := 128 * 1024
	largeData := make([]byte, dataSize)
	_, _ = rand.Read(largeData)

	// Stream write in 8 KB client chunks
	writeStream, err := client.WriteFile(ctx)
	if err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	chunkSize := 8 * 1024
	first := true
	for i := 0; i < len(largeData); i += chunkSize {
		end := i + chunkSize
		if end > len(largeData) {
			end = len(largeData)
		}

		req := &ateenvv1alpha.WriteFileRequest{
			Chunk: largeData[i:end],
		}
		if first {
			req.Path = targetPath
			req.Mode = 0755
			first = false
		}

		if err := writeStream.Send(req); err != nil {
			t.Fatalf("failed to send chunk at %d: %v", i, err)
		}
	}

	writeRes, err := writeStream.CloseAndRecv()
	if err != nil {
		t.Fatalf("WriteFile CloseAndRecv error: %v", err)
	}
	if writeRes.BytesWritten != int64(dataSize) {
		t.Fatalf("expected %d bytes written, got %d", dataSize, writeRes.BytesWritten)
	}

	// Verify file mode permissions on disk
	info, err := os.Stat(targetPath)
	if err != nil {
		t.Fatalf("failed to stat written file: %v", err)
	}
	if info.Mode().Perm() != 0755 {
		t.Fatalf("expected permissions 0755, got %v", info.Mode().Perm())
	}

	// Stream read back and compare
	readStream, err := client.ReadFile(ctx, &ateenvv1alpha.ReadFileRequest{
		Path: targetPath,
	})
	if err != nil {
		t.Fatalf("ReadFile failed: %v", err)
	}

	var readBuffer bytes.Buffer
	for {
		chunk, err := readStream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("read stream error: %v", err)
		}
		readBuffer.Write(chunk.Chunk)
	}

	if !bytes.Equal(readBuffer.Bytes(), largeData) {
		t.Fatalf("read content does not match original binary data")
	}
}

func TestSandboxConfinementAndTraversal(t *testing.T) {
	tempDir := t.TempDir()
	sandboxRoot := filepath.Join(tempDir, "workspace")
	if err := os.MkdirAll(sandboxRoot, 0755); err != nil {
		t.Fatalf("failed to create sandbox root: %v", err)
	}

	client, cleanup := setupTestFileSystemServer(t, Config{RootDirectory: sandboxRoot})
	defer cleanup()

	ctx := context.Background()

	// 1. Attempt to write outside sandbox root (absolute path escape)
	outsidePath := filepath.Join(tempDir, "outside.txt")
	writeStream, err := client.WriteFile(ctx)
	if err != nil {
		t.Fatalf("WriteFile init failed: %v", err)
	}
	_ = writeStream.Send(&ateenvv1alpha.WriteFileRequest{
		Path:  outsidePath,
		Chunk: []byte("malicious write"),
	})
	_, err = writeStream.CloseAndRecv()
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for path outside sandbox, got %v", err)
	}

	// 2. Attempt path traversal escape (../..)
	traversalPath := filepath.Join(sandboxRoot, "..", "escape.txt")
	writeStream2, err := client.WriteFile(ctx)
	if err != nil {
		t.Fatalf("WriteFile init failed: %v", err)
	}
	_ = writeStream2.Send(&ateenvv1alpha.WriteFileRequest{
		Path:  traversalPath,
		Chunk: []byte("traversal write"),
	})
	_, err = writeStream2.CloseAndRecv()
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for path traversal, got %v", err)
	}

	// 3. Attempt read outside sandbox
	readStream, err := client.ReadFile(ctx, &ateenvv1alpha.ReadFileRequest{
		Path: "/etc/passwd",
	})
	if err != nil {
		t.Fatalf("ReadFile call failed: %v", err)
	}
	_, err = readStream.Recv()
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for /etc/passwd, got %v", err)
	}

	// 4. Relative path should successfully stay inside sandboxRoot
	writeStream3, err := client.WriteFile(ctx)
	if err != nil {
		t.Fatalf("WriteFile init failed: %v", err)
	}
	_ = writeStream3.Send(&ateenvv1alpha.WriteFileRequest{
		Path:  "relative_file.txt",
		Chunk: []byte("valid sandboxed write"),
	})
	res, err := writeStream3.CloseAndRecv()
	if err != nil {
		t.Fatalf("valid sandboxed write failed: %v", err)
	}
	if res.BytesWritten != int64(len("valid sandboxed write")) {
		t.Fatalf("expected written bytes to match")
	}

	// Verify file was written inside sandboxRoot
	expectedLocation := filepath.Join(sandboxRoot, "relative_file.txt")
	if _, err := os.Stat(expectedLocation); err != nil {
		t.Fatalf("file was not created at expected location %s: %v", expectedLocation, err)
	}
}

func TestSandboxConfinementRejectsSymlinkEscape(t *testing.T) {
	tempDir := t.TempDir()
	sandboxRoot := filepath.Join(tempDir, "workspace")
	outsideDir := filepath.Join(tempDir, "outside")
	for _, dir := range []string{sandboxRoot, outsideDir} {
		if err := os.MkdirAll(dir, 0755); err != nil {
			t.Fatalf("failed to create %s: %v", dir, err)
		}
	}

	outsideFile := filepath.Join(outsideDir, "secret.txt")
	outsideContent := []byte("outside secret")
	if err := os.WriteFile(outsideFile, outsideContent, 0644); err != nil {
		t.Fatalf("failed to write outside file: %v", err)
	}
	insideFile := filepath.Join(sandboxRoot, "inside.txt")
	if err := os.WriteFile(insideFile, []byte("inside"), 0644); err != nil {
		t.Fatalf("failed to write inside file: %v", err)
	}

	links := map[string]string{
		"filelink":        outsideFile,
		"dirlink":         outsideDir,
		"rellink":         filepath.Join("..", "outside", "secret.txt"),
		"inrootlink":      "inside.txt",
		"absrootlink":     insideFile,
		"reenterlink":     filepath.Join("..", filepath.Base(sandboxRoot), "inside.txt"),
		"danglinglink":    filepath.Join("..", "outside", "missing.txt"),
		"danglingdirlink": filepath.Join("..", "outside", "missing-dir"),
		"hop1":            "hop2",
		"hop2":            "rellink",
	}
	for name, target := range links {
		if err := os.Symlink(target, filepath.Join(sandboxRoot, name)); err != nil {
			t.Fatalf("failed to create symlink %s -> %s: %v", name, target, err)
		}
	}

	client, cleanup := setupTestFileSystemServer(t, Config{RootDirectory: sandboxRoot})
	defer cleanup()
	ctx := context.Background()

	readAll := func(req *ateenvv1alpha.ReadFileRequest) ([]byte, error) {
		stream, err := client.ReadFile(ctx, req)
		if err != nil {
			return nil, err
		}
		var buf bytes.Buffer
		for {
			msg, err := stream.Recv()
			if err == io.EOF {
				return buf.Bytes(), nil
			}
			if err != nil {
				return nil, err
			}
			buf.Write(msg.GetChunk())
		}
	}
	writeAll := func(path string, data []byte, seekOffset int64) error {
		stream, err := client.WriteFile(ctx)
		if err != nil {
			return err
		}
		_ = stream.Send(&ateenvv1alpha.WriteFileRequest{
			Path:       path,
			Chunk:      data,
			SeekOffset: seekOffset,
		})
		_, err = stream.CloseAndRecv()
		return err
	}

	escapePaths := []string{
		"filelink",
		filepath.Join(sandboxRoot, "filelink"),
		"rellink",
		"dirlink/secret.txt",
		filepath.Join(sandboxRoot, "dirlink", "secret.txt"),
		"absrootlink",
		filepath.Join(sandboxRoot, "absrootlink"),
		"reenterlink",
		filepath.Join(sandboxRoot, "reenterlink"),
		"danglinglink",
		"danglingdirlink",
		"danglingdirlink/new.txt",
		"hop1",
		filepath.Join(sandboxRoot, "hop1"),
	}
	for _, path := range escapePaths {
		if _, err := readAll(&ateenvv1alpha.ReadFileRequest{Path: path}); status.Code(err) != codes.PermissionDenied {
			t.Errorf("ReadFile(%q) error = %v, want PermissionDenied", path, err)
		}
		if err := writeAll(path, []byte("malicious"), 0); status.Code(err) != codes.PermissionDenied {
			t.Errorf("WriteFile(%q) error = %v, want PermissionDenied", path, err)
		}
		if err := writeAll(path, []byte("malicious"), 1); status.Code(err) != codes.PermissionDenied {
			t.Errorf("WriteFile(%q, seek) error = %v, want PermissionDenied", path, err)
		}
	}

	// ReadFile with a mode creates missing parents; it must not create them through the symlink.
	createdPath := "dirlink/read-nested/created.txt"
	for _, path := range []string{createdPath, "danglinglink", "danglingdirlink/read-nested/created.txt"} {
		if _, err := readAll(&ateenvv1alpha.ReadFileRequest{Path: path, Mode: 0644}); status.Code(err) != codes.PermissionDenied {
			t.Errorf("ReadFile(%q, mode) error = %v, want PermissionDenied", path, err)
		}
	}
	for _, path := range []string{"dirlink/new.txt", filepath.Join(sandboxRoot, "dirlink", "nested", "new.txt")} {
		if err := writeAll(path, []byte("malicious"), 0); status.Code(err) != codes.PermissionDenied {
			t.Errorf("WriteFile(%q) error = %v, want PermissionDenied", path, err)
		}
	}

	data, err := os.ReadFile(outsideFile)
	if err != nil {
		t.Fatalf("failed to read outside file: %v", err)
	}
	if !bytes.Equal(data, outsideContent) {
		t.Fatalf("outside file changed to %q", data)
	}
	for _, name := range []string{
		"created.txt",
		"read-nested",
		"nested",
		"missing.txt",
		"missing-dir",
		"new.txt",
		filepath.Join("nested", "new.txt"),
	} {
		if _, err := os.Stat(filepath.Join(outsideDir, name)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("outside %s should not exist: %v", name, err)
		}
	}

	// Relative symlinks that stay inside the sandbox root still work.
	data, err = readAll(&ateenvv1alpha.ReadFileRequest{Path: "inrootlink"})
	if err != nil {
		t.Fatalf("reading in-root symlink: %v", err)
	}
	if string(data) != "inside" {
		t.Fatalf("in-root symlink content = %q, want %q", string(data), "inside")
	}
	if err := writeAll("inrootlink", []byte("updated"), 0); err != nil {
		t.Fatalf("writing through in-root symlink: %v", err)
	}
	if data, err := os.ReadFile(insideFile); err != nil || string(data) != "updated" {
		t.Fatalf("inside file after write = %q (err %v), want %q", string(data), err, "updated")
	}
}

func TestSandboxConfinementMissingRootDirectory(t *testing.T) {
	t.Run("read without mode returns NotFound without creating root", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "workspace")
		client, cleanup := setupTestFileSystemServer(t, Config{RootDirectory: root})
		defer cleanup()

		_, err := readFileAllForTest(t, client, &ateenvv1alpha.ReadFileRequest{
			Path: filepath.Join(root, "missing.txt"),
		})
		if status.Code(err) != codes.NotFound {
			t.Fatalf("ReadFile error = %v, want NotFound", err)
		}
		if _, err := os.Stat(root); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("root directory should not exist: %v", err)
		}
	})

	t.Run("read with mode creates root and parents", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "workspace")
		client, cleanup := setupTestFileSystemServer(t, Config{RootDirectory: root})
		defer cleanup()
		target := filepath.Join(root, "nested", "empty.txt")

		data, err := readFileAllForTest(t, client, &ateenvv1alpha.ReadFileRequest{
			Path: target,
			Mode: 0644,
		})
		if err != nil {
			t.Fatalf("ReadFile with mode error = %v", err)
		}
		if len(data) != 0 {
			t.Fatalf("created file content = %q, want empty", data)
		}
		if info, err := os.Stat(target); err != nil || !info.Mode().IsRegular() {
			t.Fatalf("created file stat = %v, %v; want regular file", info, err)
		}
	})

	t.Run("write creates root and parents", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "workspace")
		client, cleanup := setupTestFileSystemServer(t, Config{RootDirectory: root})
		defer cleanup()
		target := filepath.Join(root, "nested", "written.txt")

		if err := writeFileForTest(t, client, &ateenvv1alpha.WriteFileRequest{
			Path:  target,
			Chunk: []byte("hello"),
			Mode:  0644,
		}); err != nil {
			t.Fatalf("WriteFile error = %v", err)
		}
		data, err := os.ReadFile(target)
		if err != nil || string(data) != "hello" {
			t.Fatalf("written file = %q (err %v), want %q", data, err, "hello")
		}
	})

	t.Run("write negative seek with missing root is InvalidArgument", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "workspace")
		client, cleanup := setupTestFileSystemServer(t, Config{RootDirectory: root})
		defer cleanup()

		err := writeFileForTest(t, client, &ateenvv1alpha.WriteFileRequest{
			Path:       filepath.Join(root, "file.txt"),
			Chunk:      []byte("x"),
			SeekOffset: -1,
		})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("WriteFile error = %v, want InvalidArgument", err)
		}
	})
}

func TestSandboxConfinementRootDirectoryCleansToSlash(t *testing.T) {
	cases := []struct {
		name          string
		rootDirectory string
	}{
		{name: "double slash", rootDirectory: "//"},
		{name: "dot", rootDirectory: "/."},
		{name: "dotdot", rootDirectory: "/foo/.."},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			target := filepath.Join(t.TempDir(), "file.txt")
			client, cleanup := setupTestFileSystemServer(t, Config{RootDirectory: tc.rootDirectory})
			defer cleanup()

			if err := writeFileForTest(t, client, &ateenvv1alpha.WriteFileRequest{
				Path:  target,
				Chunk: []byte("ok"),
				Mode:  0644,
			}); err != nil {
				t.Fatalf("WriteFile error = %v", err)
			}
			data, err := readFileAllForTest(t, client, &ateenvv1alpha.ReadFileRequest{Path: target})
			if err != nil || string(data) != "ok" {
				t.Fatalf("ReadFile = %q (err %v), want %q", data, err, "ok")
			}
		})
	}
}

func TestSandboxConfinementUnreadableRootDirectory(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	root := filepath.Join(t.TempDir(), "workspace")
	if err := os.MkdirAll(root, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "inside.txt"), []byte("inside"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(root, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(root, 0755)
	})

	client, cleanup := setupTestFileSystemServer(t, Config{RootDirectory: root})
	defer cleanup()

	_, err := readFileAllForTest(t, client, &ateenvv1alpha.ReadFileRequest{Path: "inside.txt"})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("ReadFile error = %v, want PermissionDenied", err)
	}
	if msg := status.Convert(err).Message(); !strings.HasPrefix(msg, "permission denied reading ") {
		t.Fatalf("ReadFile message = %q, want reading format", msg)
	}

	_, err = readFileAllForTest(t, client, &ateenvv1alpha.ReadFileRequest{Path: "new.txt", Mode: 0644})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("ReadFile with mode error = %v, want PermissionDenied", err)
	}
	if msg := status.Convert(err).Message(); !strings.HasPrefix(msg, "permission denied reading ") {
		t.Fatalf("ReadFile with mode message = %q, want reading format", msg)
	}

	err = writeFileForTest(t, client, &ateenvv1alpha.WriteFileRequest{
		Path:  "inside.txt",
		Chunk: []byte("outside"),
	})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("WriteFile error = %v, want PermissionDenied", err)
	}
	if msg := status.Convert(err).Message(); !strings.HasPrefix(msg, "permission denied opening ") {
		t.Fatalf("WriteFile message = %q, want opening format", msg)
	}
}

func TestSandboxConfinementMasksModeBits(t *testing.T) {
	root := t.TempDir()
	client, cleanup := setupTestFileSystemServer(t, Config{RootDirectory: root})
	defer cleanup()

	for _, mode := range []uint32{0o100644, 0o1755, 0o4755} {
		t.Run(fmt.Sprintf("mode_%o", mode), func(t *testing.T) {
			writePath := filepath.Join(root, fmt.Sprintf("write-%o.txt", mode))
			if err := writeFileForTest(t, client, &ateenvv1alpha.WriteFileRequest{
				Path:  writePath,
				Chunk: []byte("data"),
				Mode:  mode,
			}); err != nil {
				t.Fatalf("WriteFile error = %v", err)
			}
			if info, err := os.Stat(writePath); err != nil {
				t.Fatalf("written file stat: %v", err)
			} else if got, want := info.Mode().Perm(), os.FileMode(mode).Perm(); got != want {
				t.Fatalf("written file mode = %o, want %o", got, want)
			}

			readPath := filepath.Join(root, fmt.Sprintf("read-%o.txt", mode))
			data, err := readFileAllForTest(t, client, &ateenvv1alpha.ReadFileRequest{
				Path: readPath,
				Mode: mode,
			})
			if err != nil {
				t.Fatalf("ReadFile with mode error = %v", err)
			}
			if len(data) != 0 {
				t.Fatalf("created file content = %q, want empty", data)
			}
			if info, err := os.Stat(readPath); err != nil {
				t.Fatalf("created file stat: %v", err)
			} else if got, want := info.Mode().Perm(), os.FileMode(mode).Perm(); got != want {
				t.Fatalf("created file mode = %o, want %o", got, want)
			}
		})
	}

	t.Run("mode_masking_to_zero", func(t *testing.T) {
		writePath := filepath.Join(root, "write-zero.txt")
		if err := writeFileForTest(t, client, &ateenvv1alpha.WriteFileRequest{
			Path:  writePath,
			Chunk: []byte("data"),
			Mode:  0o100000,
		}); err != nil {
			t.Fatalf("WriteFile error = %v", err)
		}
		if info, err := os.Stat(writePath); err != nil {
			t.Fatalf("written file stat: %v", err)
		} else if got := info.Mode().Perm(); got != 0 {
			t.Fatalf("written file mode = %o, want 0", got)
		}

		readPath := filepath.Join(root, "read-zero.txt")
		_, err := readFileAllForTest(t, client, &ateenvv1alpha.ReadFileRequest{
			Path: readPath,
			Mode: 0o100000,
		})
		if status.Code(err) != codes.NotFound {
			t.Fatalf("ReadFile error = %v, want NotFound", err)
		}
		if _, err := os.Stat(readPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("file should not be created: %v", err)
		}
	})
}

func TestReadFileNotFound(t *testing.T) {
	client, cleanup := setupTestFileSystemServer(t)
	defer cleanup()

	ctx := context.Background()
	stream, err := client.ReadFile(ctx, &ateenvv1alpha.ReadFileRequest{
		Path: "/non/existent/path/for/sure.txt",
	})
	if err != nil {
		t.Fatalf("unexpected RPC error on call: %v", err)
	}

	_, err = stream.Recv()
	if status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound, got %v", err)
	}
}

func TestReadFileEmptyPath(t *testing.T) {
	client, cleanup := setupTestFileSystemServer(t)
	defer cleanup()

	ctx := context.Background()
	stream, err := client.ReadFile(ctx, &ateenvv1alpha.ReadFileRequest{
		Path: "",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	_, err = stream.Recv()
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument, got %v", err)
	}
}

func TestWriteFileMissingPath(t *testing.T) {
	client, cleanup := setupTestFileSystemServer(t)
	defer cleanup()

	ctx := context.Background()
	writeStream, err := client.WriteFile(ctx)
	if err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	// Send chunk with missing path on first message
	_ = writeStream.Send(&ateenvv1alpha.WriteFileRequest{
		Path:  "",
		Chunk: []byte("orphan chunk"),
	})

	_, err = writeStream.CloseAndRecv()
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for missing path, got %v", err)
	}
}

func TestWriteFileSeekOffset(t *testing.T) {
	tempDir := t.TempDir()
	client, cleanup := setupTestFileSystemServer(t, Config{RootDirectory: tempDir})
	defer cleanup()
	ctx := context.Background()
	target := filepath.Join(tempDir, "seek.txt")

	write := func(req *ateenvv1alpha.WriteFileRequest) (*ateenvv1alpha.WriteFileResponse, error) {
		stream, err := client.WriteFile(ctx)
		if err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		if err := stream.Send(req); err != nil {
			t.Fatalf("send: %v", err)
		}
		return stream.CloseAndRecv()
	}
	content := func() string {
		data, err := os.ReadFile(target)
		if err != nil {
			t.Fatalf("reading %s: %v", target, err)
		}
		return string(data)
	}

	if _, err := write(&ateenvv1alpha.WriteFileRequest{Path: target, Chunk: []byte("hello world")}); err != nil {
		t.Fatalf("initial write: %v", err)
	}

	// Overwrite in the middle: bytes before and after the range are kept.
	res, err := write(&ateenvv1alpha.WriteFileRequest{Path: target, Chunk: []byte("W"), SeekOffset: 6})
	if err != nil {
		t.Fatalf("seek write: %v", err)
	}
	if res.GetBytesWritten() != 1 || content() != "hello World" {
		t.Fatalf("after seek write: bytes=%d content=%q", res.GetBytesWritten(), content())
	}

	// Past the end: the gap is zero-filled.
	if _, err := write(&ateenvv1alpha.WriteFileRequest{Path: target, Chunk: []byte("!"), SeekOffset: 13}); err != nil {
		t.Fatalf("seek past end: %v", err)
	}
	if content() != "hello World\x00\x00!" {
		t.Fatalf("after seek past end: %q", content())
	}

	// Offset zero (the default) replaces the file.
	if _, err := write(&ateenvv1alpha.WriteFileRequest{Path: target, Chunk: []byte("new")}); err != nil {
		t.Fatalf("plain write: %v", err)
	}
	if content() != "new" {
		t.Fatalf("after plain write: %q", content())
	}

	if _, err := write(&ateenvv1alpha.WriteFileRequest{Path: target, Chunk: []byte("x"), SeekOffset: -1}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("negative offset: expected InvalidArgument, got %v", err)
	}
}

func TestReadFileWithModeCreatesMissingFile(t *testing.T) {
	tempDir := t.TempDir()
	client, cleanup := setupTestFileSystemServer(t, Config{RootDirectory: tempDir})
	defer cleanup()
	ctx := context.Background()

	readAll := func(req *ateenvv1alpha.ReadFileRequest) ([]byte, error) {
		stream, err := client.ReadFile(ctx, req)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		var buf bytes.Buffer
		for {
			msg, err := stream.Recv()
			if err == io.EOF {
				return buf.Bytes(), nil
			}
			if err != nil {
				return nil, err
			}
			buf.Write(msg.GetChunk())
		}
	}

	// Without a mode a missing file is NotFound and nothing is created.
	target := filepath.Join(tempDir, "sub", "new.txt")
	if _, err := readAll(&ateenvv1alpha.ReadFileRequest{Path: target}); status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound, got %v", err)
	}
	if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("file should not exist yet: %v", err)
	}

	// With a mode the file (and parent) is created empty with that mode.
	data, err := readAll(&ateenvv1alpha.ReadFileRequest{Path: target, Mode: 0600})
	if err != nil {
		t.Fatalf("read with mode: %v", err)
	}
	if len(data) != 0 {
		t.Fatalf("expected empty content, got %q", data)
	}
	info, err := os.Stat(target)
	if err != nil {
		t.Fatalf("stat created file: %v", err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("mode = %o, want 600", info.Mode().Perm())
	}

	// An existing file is returned unchanged, mode or not.
	if err := os.WriteFile(target, []byte("content"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(target, 0644); err != nil {
		t.Fatal(err)
	}
	data, err = readAll(&ateenvv1alpha.ReadFileRequest{Path: target, Mode: 0755})
	if err != nil {
		t.Fatalf("read existing with mode: %v", err)
	}
	if string(data) != "content" {
		t.Fatalf("content = %q", data)
	}
	if info, _ := os.Stat(target); info.Mode().Perm() != 0644 {
		t.Fatalf("existing file mode changed to %o", info.Mode().Perm())
	}
}
