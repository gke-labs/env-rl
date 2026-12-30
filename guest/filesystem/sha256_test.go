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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const emptySHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func listTempFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir(%q): %v", dir, err)
	}
	var out []string
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".sha256-") {
			out = append(out, e.Name())
		}
	}
	return out
}

// TestSH1ReadFileReportsSHA256 checks SH-1: ReadFile sends data chunks with
// sha256 == "" and finishes with one trailing ReadFileResponse carrying empty
// chunk and the lowercase 64-char hex SHA-256 of all bytes read.
func TestSH1ReadFileReportsSHA256(t *testing.T) {
	dir := t.TempDir()
	client, cleanup := setupTestFileSystemServer(t, Config{
		RootDirectory:  dir,
		ReadBufferSize: 16,
	})
	defer cleanup()

	cases := []struct {
		name string
		data []byte
	}{
		{"single-chunk", []byte("hello sha256")},
		{"multi-chunk", bytes.Repeat([]byte("abcdefghij0123456789"), 10)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(dir, tc.name+".bin")
			if err := os.WriteFile(p, tc.data, 0644); err != nil {
				t.Fatal(err)
			}
			stream, err := client.ReadFile(context.Background(), &ateenvv1alpha.ReadFileRequest{Path: tc.name + ".bin"})
			if err != nil {
				t.Fatalf("ReadFile: %v", err)
			}
			var msgs []*ateenvv1alpha.ReadFileResponse
			for {
				msg, err := stream.Recv()
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					t.Fatalf("Recv: %v", err)
				}
				msgs = append(msgs, msg)
			}
			if len(msgs) < 2 {
				t.Fatalf("got %d messages, want at least 2 (data + trailing sha256)", len(msgs))
			}
			var got []byte
			for i, m := range msgs[:len(msgs)-1] {
				if m.GetSha256() != "" {
					t.Errorf("data message %d carried sha256=%q, want empty", i, m.GetSha256())
				}
				if len(m.GetChunk()) == 0 {
					t.Errorf("data message %d had empty chunk", i)
				}
				got = append(got, m.GetChunk()...)
			}
			last := msgs[len(msgs)-1]
			if len(last.GetChunk()) != 0 {
				t.Errorf("trailing message had non-empty chunk (%d bytes)", len(last.GetChunk()))
			}
			if want := sha256Hex(tc.data); last.GetSha256() != want {
				t.Errorf("trailing sha256 = %q, want %q", last.GetSha256(), want)
			}
			if !bytes.Equal(got, tc.data) {
				t.Errorf("payload mismatch: got %d bytes, want %d", len(got), len(tc.data))
			}
		})
	}
}

// TestSH2ReadFileEmptyReportsSHA256 checks SH-2: ReadFile on a 0-byte file
// (including one created by ReadFileRequest.mode != 0) sends one final message
// with empty chunk and the empty-string SHA-256 digest.
func TestSH2ReadFileEmptyReportsSHA256(t *testing.T) {
	dir := t.TempDir()
	client, cleanup := setupTestFileSystemServer(t, Config{RootDirectory: dir})
	defer cleanup()

	if err := os.WriteFile(filepath.Join(dir, "existing-empty.txt"), nil, 0644); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		req  *ateenvv1alpha.ReadFileRequest
	}{
		{"existing-empty", &ateenvv1alpha.ReadFileRequest{Path: "existing-empty.txt"}},
		{"created-by-mode", &ateenvv1alpha.ReadFileRequest{Path: "nested/created-empty.txt", Mode: 0644}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stream, err := client.ReadFile(context.Background(), tc.req)
			if err != nil {
				t.Fatalf("ReadFile: %v", err)
			}
			var msgs []*ateenvv1alpha.ReadFileResponse
			for {
				msg, err := stream.Recv()
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					t.Fatalf("Recv: %v", err)
				}
				msgs = append(msgs, msg)
			}
			if len(msgs) != 1 {
				t.Fatalf("got %d messages, want 1", len(msgs))
			}
			if len(msgs[0].GetChunk()) != 0 {
				t.Errorf("chunk len = %d, want 0", len(msgs[0].GetChunk()))
			}
			if msgs[0].GetSha256() != emptySHA256 {
				t.Errorf("sha256 = %q, want %q", msgs[0].GetSha256(), emptySHA256)
			}
		})
	}
}

type failingReadStream struct {
	grpc.ServerStream
	ctx       context.Context
	failAfter int
	sent      []*ateenvv1alpha.ReadFileResponse
	sendErr   error
}

func (s *failingReadStream) Context() context.Context { return s.ctx }

func (s *failingReadStream) Send(m *ateenvv1alpha.ReadFileResponse) error {
	cp := &ateenvv1alpha.ReadFileResponse{
		Chunk:  append([]byte(nil), m.GetChunk()...),
		Sha256: m.GetSha256(),
	}
	s.sent = append(s.sent, cp)
	if len(s.sent) > s.failAfter {
		return s.sendErr
	}
	return nil
}

// TestSH3ReadFileErrorOmitsSHA256 checks SH-3: ReadFile errors on open or
// mid-stream return that gRPC error and send no trailing sha256 message.
func TestSH3ReadFileErrorOmitsSHA256(t *testing.T) {
	dir := t.TempDir()
	client, cleanup := setupTestFileSystemServer(t, Config{RootDirectory: dir, ReadBufferSize: 8})
	defer cleanup()

	if err := os.Mkdir(filepath.Join(dir, "adir"), 0755); err != nil {
		t.Fatal(err)
	}
	noRead := filepath.Join(dir, "noread.txt")
	if err := os.WriteFile(noRead, []byte("secret"), 0000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(noRead, 0644) })

	for _, tc := range []struct {
		name string
		path string
		code codes.Code
	}{
		{"not-found", "missing.txt", codes.NotFound},
		{"empty-path", "", codes.InvalidArgument},
		{"outside-root", "../escape.txt", codes.PermissionDenied},
		{"directory", "adir", codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stream, err := client.ReadFile(context.Background(), &ateenvv1alpha.ReadFileRequest{Path: tc.path})
			if err != nil {
				if status.Code(err) != tc.code {
					t.Fatalf("code = %v, want %v (%v)", status.Code(err), tc.code, err)
				}
				return
			}
			for {
				msg, err := stream.Recv()
				if err != nil {
					if status.Code(err) != tc.code {
						t.Fatalf("code = %v, want %v (%v)", status.Code(err), tc.code, err)
					}
					return
				}
				if msg.GetSha256() != "" {
					t.Errorf("received unexpected sha256 %q before error", msg.GetSha256())
				}
			}
		})
	}

	t.Run("permission-denied-file", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("running as root bypasses permission checks")
		}
		stream, err := client.ReadFile(context.Background(), &ateenvv1alpha.ReadFileRequest{Path: "noread.txt"})
		if err != nil {
			if status.Code(err) != codes.PermissionDenied {
				t.Fatalf("code = %v, want PermissionDenied", status.Code(err))
			}
			return
		}
		for {
			msg, err := stream.Recv()
			if err != nil {
				if status.Code(err) != codes.PermissionDenied {
					t.Fatalf("code = %v, want PermissionDenied (%v)", status.Code(err), err)
				}
				return
			}
			if msg.GetSha256() != "" {
				t.Errorf("unexpected sha256 %q", msg.GetSha256())
			}
		}
	})

	t.Run("mid-stream-send-error", func(t *testing.T) {
		p := filepath.Join(dir, "multi.bin")
		if err := os.WriteFile(p, bytes.Repeat([]byte("01234567"), 4), 0644); err != nil {
			t.Fatal(err)
		}
		svc := NewService(Config{RootDirectory: dir, ReadBufferSize: 8})
		fs := &failingReadStream{
			ctx:       context.Background(),
			failAfter: 1,
			sendErr:   status.Error(codes.Canceled, "client canceled"),
		}
		err := svc.ReadFile(&ateenvv1alpha.ReadFileRequest{Path: "multi.bin"}, fs)
		if status.Code(err) != codes.Canceled {
			t.Fatalf("code = %v, want Canceled (%v)", status.Code(err), err)
		}
		if len(fs.sent) != 2 {
			t.Fatalf("attempted Send count = %d, want 2", len(fs.sent))
		}
		for i, m := range fs.sent {
			if m.GetSha256() != "" {
				t.Errorf("sent[%d] carried sha256=%q on mid-stream error", i, m.GetSha256())
			}
		}
	})
}

// TestSH4WriteFileReportsSHA256 checks SH-4: WriteFile with seek_offset == 0
// and expected_sha256 == "" returns WriteFileResponse.sha256, handles a single
// empty-chunk message, and rejects an empty stream with InvalidArgument.
func TestSH4WriteFileReportsSHA256(t *testing.T) {
	dir := t.TempDir()
	client, cleanup := setupTestFileSystemServer(t, Config{RootDirectory: dir})
	defer cleanup()

	t.Run("multi-chunk", func(t *testing.T) {
		stream, err := client.WriteFile(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		parts := [][]byte{[]byte("first "), []byte("second "), []byte("third")}
		for i, part := range parts {
			req := &ateenvv1alpha.WriteFileRequest{Chunk: part}
			if i == 0 {
				req.Path = "out.txt"
			}
			if err := stream.Send(req); err != nil {
				t.Fatal(err)
			}
		}
		resp, err := stream.CloseAndRecv()
		if err != nil {
			t.Fatalf("CloseAndRecv: %v", err)
		}
		wantBytes := []byte("first second third")
		if resp.GetBytesWritten() != int64(len(wantBytes)) {
			t.Errorf("bytes_written = %d, want %d", resp.GetBytesWritten(), len(wantBytes))
		}
		if want := sha256Hex(wantBytes); resp.GetSha256() != want {
			t.Errorf("sha256 = %q, want %q", resp.GetSha256(), want)
		}
	})

	t.Run("single-empty-chunk", func(t *testing.T) {
		stream, err := client.WriteFile(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.Send(&ateenvv1alpha.WriteFileRequest{Path: "empty.txt"}); err != nil {
			t.Fatal(err)
		}
		resp, err := stream.CloseAndRecv()
		if err != nil {
			t.Fatalf("CloseAndRecv: %v", err)
		}
		if resp.GetBytesWritten() != 0 {
			t.Errorf("bytes_written = %d, want 0", resp.GetBytesWritten())
		}
		if resp.GetSha256() != emptySHA256 {
			t.Errorf("sha256 = %q, want %q", resp.GetSha256(), emptySHA256)
		}
	})

	t.Run("empty-stream", func(t *testing.T) {
		stream, err := client.WriteFile(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		_, err = stream.CloseAndRecv()
		if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "no file data received") {
			t.Fatalf("err = %v, want InvalidArgument(no file data received)", err)
		}
	})
}

type scriptedWriteStream struct {
	grpc.ServerStream
	ctx     context.Context
	reqs    []*ateenvv1alpha.WriteFileRequest
	idx     int
	onRecv  func(idx int) error
	resp    *ateenvv1alpha.WriteFileResponse
	recvErr error
}

func (s *scriptedWriteStream) Context() context.Context { return s.ctx }

func (s *scriptedWriteStream) Recv() (*ateenvv1alpha.WriteFileRequest, error) {
	if s.onRecv != nil {
		if err := s.onRecv(s.idx); err != nil {
			return nil, err
		}
	}
	if s.idx >= len(s.reqs) {
		if s.recvErr != nil {
			return nil, s.recvErr
		}
		return nil, io.EOF
	}
	req := s.reqs[s.idx]
	s.idx++
	return req, nil
}

func (s *scriptedWriteStream) SendAndClose(resp *ateenvv1alpha.WriteFileResponse) error {
	s.resp = resp
	return nil
}

// directCreateMode returns the effective file permission bits produced by an
// ordinary os.OpenFile(O_CREATE|O_EXCL) at requested mode under the test
// process's current umask. This serves as an independent oracle that does not
// share implementation with applyProcessUmask.
func directCreateMode(t *testing.T, requested os.FileMode) os.FileMode {
	t.Helper()
	p := filepath.Join(t.TempDir(), "mode-oracle")
	f, err := os.OpenFile(p, os.O_WRONLY|os.O_CREATE|os.O_EXCL, requested)
	if err != nil {
		t.Fatalf("create mode oracle: %v", err)
	}
	info, err := f.Stat()
	_ = f.Close()
	if err != nil {
		t.Fatalf("stat mode oracle: %v", err)
	}
	return info.Mode().Perm()
}

// TestSH5WriteFileExpectedSHA256MatchAtomicRename checks SH-5: verified writes
// stage into a 0600 sibling .sha256-* temp file, preserve existing regular
// file modes, apply umask to new files, replace symlinks (including symlinks
// to directories), and reject root or existing directories before creating any
// temp file.
func TestSH5WriteFileExpectedSHA256MatchAtomicRename(t *testing.T) {
	parent := t.TempDir()
	dir := filepath.Join(parent, "root")
	if err := os.Mkdir(dir, 0755); err != nil {
		t.Fatal(err)
	}
	svc := NewService(Config{RootDirectory: dir})
	wantMode0755 := directCreateMode(t, 0755)
	wantMode0644 := directCreateMode(t, 0644)

	t.Run("stages-0600-temp-file-and-renames-new-file", func(t *testing.T) {
		data := []byte("verified payload")
		want := sha256Hex(data)
		var sawTempMode os.FileMode
		var sawTempName string
		ws := &scriptedWriteStream{
			ctx: context.Background(),
			reqs: []*ateenvv1alpha.WriteFileRequest{
				{Path: "new.bin", Mode: 0755, ExpectedSha256: want, Chunk: data[:8]},
				{Chunk: data[8:]},
			},
			onRecv: func(idx int) error {
				if idx == 1 {
					temps := listTempFiles(t, dir)
					if len(temps) != 1 {
						t.Fatalf("during write: temp files = %v, want 1", temps)
					}
					sawTempName = temps[0]
					info, err := os.Lstat(filepath.Join(dir, sawTempName))
					if err != nil {
						t.Fatalf("Lstat temp: %v", err)
					}
					sawTempMode = info.Mode().Perm()
					if _, err := os.Lstat(filepath.Join(dir, "new.bin")); !errors.Is(err, os.ErrNotExist) {
						t.Errorf("target appeared before rename: %v", err)
					}
				}
				return nil
			},
		}
		if err := svc.WriteFile(ws); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		if sawTempMode != 0600 {
			t.Errorf("temp file mode during write = %04o, want 0600", sawTempMode)
		}
		if ws.resp.GetSha256() != want || ws.resp.GetBytesWritten() != int64(len(data)) {
			t.Errorf("resp = %+v, want bytes=%d sha256=%s", ws.resp, len(data), want)
		}
		if temps := listTempFiles(t, dir); len(temps) != 0 {
			t.Errorf("leftover temp files: %v", temps)
		}
		got, err := os.ReadFile(filepath.Join(dir, "new.bin"))
		if err != nil || !bytes.Equal(got, data) {
			t.Fatalf("read back = %q, %v; want %q", got, err, data)
		}
		info, err := os.Lstat(filepath.Join(dir, "new.bin"))
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != wantMode0755 {
			t.Errorf("final mode = %04o, want %04o (direct-create oracle)", info.Mode().Perm(), wantMode0755)
		}
	})

	t.Run("preserves-existing-regular-file-mode", func(t *testing.T) {
		p := filepath.Join(dir, "existing.txt")
		if err := os.WriteFile(p, []byte("old"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(p, 0600); err != nil {
			t.Fatal(err)
		}
		data := []byte("new content")
		ws := &scriptedWriteStream{
			ctx: context.Background(),
			reqs: []*ateenvv1alpha.WriteFileRequest{
				{Path: "existing.txt", Mode: 0755, ExpectedSha256: sha256Hex(data), Chunk: data},
			},
		}
		if err := svc.WriteFile(ws); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		info, err := os.Lstat(p)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0600 {
			t.Errorf("mode = %04o, want preserved 0600", info.Mode().Perm())
		}
	})

	t.Run("replaces-symlink-to-file-and-symlink-to-dir", func(t *testing.T) {
		realFile := filepath.Join(dir, "real.txt")
		if err := os.WriteFile(realFile, []byte("keep-real"), 0644); err != nil {
			t.Fatal(err)
		}
		linkFile := filepath.Join(dir, "link-to-file")
		if err := os.Symlink(realFile, linkFile); err != nil {
			t.Fatal(err)
		}
		realDir := filepath.Join(dir, "real-dir")
		if err := os.Mkdir(realDir, 0755); err != nil {
			t.Fatal(err)
		}
		linkDir := filepath.Join(dir, "link-to-dir")
		if err := os.Symlink(realDir, linkDir); err != nil {
			t.Fatal(err)
		}

		for _, name := range []string{"link-to-file", "link-to-dir"} {
			data := []byte("replaced " + name)
			ws := &scriptedWriteStream{
				ctx: context.Background(),
				reqs: []*ateenvv1alpha.WriteFileRequest{
					{Path: name, Mode: 0, ExpectedSha256: sha256Hex(data), Chunk: data},
				},
			}
			if err := svc.WriteFile(ws); err != nil {
				t.Fatalf("WriteFile(%s): %v", name, err)
			}
			p := filepath.Join(dir, name)
			info, err := os.Lstat(p)
			if err != nil {
				t.Fatal(err)
			}
			if !info.Mode().IsRegular() {
				t.Errorf("%s mode = %v, want regular file replacing symlink", name, info.Mode())
			}
			if info.Mode().Perm() != wantMode0644 {
				t.Errorf("%s perm = %04o, want %04o (direct-create oracle)", name, info.Mode().Perm(), wantMode0644)
			}
		}
		gotReal, err := os.ReadFile(realFile)
		if err != nil || string(gotReal) != "keep-real" {
			t.Errorf("symlink referent modified: %q, %v", gotReal, err)
		}
	})

	t.Run("rejects-root-and-existing-dir-before-temp-file", func(t *testing.T) {
		subDir := filepath.Join(dir, "existing-dir")
		if err := os.Mkdir(subDir, 0755); err != nil {
			t.Fatal(err)
		}
		for _, target := range []string{".", dir, "existing-dir"} {
			ws := &scriptedWriteStream{
				ctx: context.Background(),
				reqs: []*ateenvv1alpha.WriteFileRequest{
					{Path: target, ExpectedSha256: emptySHA256},
				},
			}
			err := svc.WriteFile(ws)
			if status.Code(err) != codes.InvalidArgument {
				t.Errorf("WriteFile(%q) code = %v, want InvalidArgument (%v)", target, status.Code(err), err)
			}
		}
		if temps := listTempFiles(t, parent); len(temps) != 0 {
			t.Errorf("temp files appeared in filepath.Dir(rootDir): %v", temps)
		}
		if temps := listTempFiles(t, dir); len(temps) != 0 {
			t.Errorf("temp files appeared in rootDir: %v", temps)
		}
	})

	t.Run("probe-mode-with-umask-matches-direct-create", func(t *testing.T) {
		probeDir := t.TempDir()
		root, err := os.OpenRoot(probeDir)
		if err != nil {
			t.Fatalf("OpenRoot: %v", err)
		}
		defer root.Close()
		wantMode0777 := directCreateMode(t, 0777)
		wantMode0666 := directCreateMode(t, 0666)
		for _, tc := range []struct {
			requested os.FileMode
			want      os.FileMode
		}{
			{0777, wantMode0777},
			{0666, wantMode0666},
			{0755, wantMode0755},
			{0644, wantMode0644},
		} {
			got, err := probeModeWithUmask(root, ".", tc.requested)
			if err != nil {
				t.Fatalf("probeModeWithUmask(root, %04o): %v", tc.requested, err)
			}
			if got != tc.want {
				t.Errorf("probeModeWithUmask(root, %04o) = %04o, want %04o", tc.requested, got, tc.want)
			}
		}
		if temps := listTempFiles(t, probeDir); len(temps) != 0 {
			t.Errorf("leftover probe files: %v", temps)
		}
	})

	t.Run("parse-proc-status-umask", func(t *testing.T) {
		if m, ok := parseProcStatusUmask([]byte("Name:\ttest\nUmask:\t0027\nState:\tR\n")); !ok || m != 0o027 {
			t.Errorf("valid Umask = (%04o, %v), want (0027, true)", m, ok)
		}
		if _, ok := parseProcStatusUmask([]byte("Name:\ttest\nState:\tR\n")); ok {
			t.Errorf("missing Umask line unexpectedly succeeded")
		}
		if _, ok := parseProcStatusUmask([]byte("Name:\ttest\nUmask:\tnot-octal\n")); ok {
			t.Errorf("malformed Umask line unexpectedly succeeded")
		}
	})

	t.Run("new-file-umask-and-mode-masking", func(t *testing.T) {
		wantMode0777 := directCreateMode(t, 0777)
		wantMode0666 := directCreateMode(t, 0666)
		for _, tc := range []struct {
			name string
			mode uint32
			want os.FileMode
		}{
			{"mode-0777", 0o777, wantMode0777},
			{"mode-0666", 0o666, wantMode0666},
			{"mode-setuid-0755", uint32(os.ModeSetuid | 0o755), wantMode0755},
			{"mode-0100644", 0o100644, wantMode0644},
		} {
			data := []byte("payload-" + tc.name)
			ws := &scriptedWriteStream{
				ctx: context.Background(),
				reqs: []*ateenvv1alpha.WriteFileRequest{
					{Path: tc.name + ".bin", Mode: tc.mode, ExpectedSha256: sha256Hex(data), Chunk: data},
				},
			}
			if err := svc.WriteFile(ws); err != nil {
				t.Fatalf("WriteFile(%s): %v", tc.name, err)
			}
			info, err := os.Lstat(filepath.Join(dir, tc.name+".bin"))
			if err != nil {
				t.Fatal(err)
			}
			if info.Mode() != tc.want {
				t.Errorf("%s mode = %v (%04o), want %v (%04o)", tc.name, info.Mode(), info.Mode().Perm(), tc.want, tc.want)
			}
		}
	})

	t.Run("preserves-existing-0755-0640-0444-and-clears-sticky-bit", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			initMode os.FileMode
			wantPerm os.FileMode
		}{
			{"keep-0755", 0755, 0755},
			{"keep-0640", 0640, 0640},
			{"keep-0444", 0444, 0444},
			{"clear-sticky", os.ModeSticky | 0644, 0644},
		} {
			p := filepath.Join(dir, tc.name+".txt")
			if err := os.WriteFile(p, []byte("old"), 0644); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(p, tc.initMode); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(p, 0644) })
			data := []byte("new-" + tc.name)
			ws := &scriptedWriteStream{
				ctx: context.Background(),
				reqs: []*ateenvv1alpha.WriteFileRequest{
					{Path: tc.name + ".txt", Mode: 0600, ExpectedSha256: sha256Hex(data), Chunk: data},
				},
			}
			if err := svc.WriteFile(ws); err != nil {
				t.Fatalf("WriteFile(%s): %v", tc.name, err)
			}
			info, err := os.Lstat(p)
			if err != nil {
				t.Fatal(err)
			}
			if info.Mode() != tc.wantPerm {
				t.Errorf("%s mode = %v (%04o), want %v (%04o)", tc.name, info.Mode(), info.Mode().Perm(), tc.wantPerm, tc.wantPerm)
			}
		}
	})

	t.Run("rejects-symlinked-parent-escape", func(t *testing.T) {
		outside := t.TempDir()
		if err := os.Symlink(outside, filepath.Join(dir, "sym-parent-out")); err != nil {
			t.Fatal(err)
		}
		data := []byte("escape")
		ws := &scriptedWriteStream{
			ctx: context.Background(),
			reqs: []*ateenvv1alpha.WriteFileRequest{
				{Path: "sym-parent-out/escaped.txt", ExpectedSha256: sha256Hex(data), Chunk: data},
			},
		}
		err := svc.WriteFile(ws)
		if status.Code(err) != codes.PermissionDenied {
			t.Fatalf("WriteFile via escaping parent symlink: code = %v, want PermissionDenied (%v)", status.Code(err), err)
		}
		if entries, err := os.ReadDir(outside); err != nil || len(entries) != 0 {
			t.Errorf("outside dir modified: entries=%v, err=%v", entries, err)
		}
	})

	t.Run("missing-root-dir-with-dot-rejected-without-creating-root", func(t *testing.T) {
		missingRoot := filepath.Join(t.TempDir(), "does-not-exist")
		missingSvc := NewService(Config{RootDirectory: missingRoot})
		ws := &scriptedWriteStream{
			ctx: context.Background(),
			reqs: []*ateenvv1alpha.WriteFileRequest{
				{Path: ".", ExpectedSha256: emptySHA256},
			},
		}
		err := missingSvc.WriteFile(ws)
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("WriteFile(.) on missing root: code = %v, want InvalidArgument (%v)", status.Code(err), err)
		}
		if _, statErr := os.Lstat(missingRoot); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("missing rootDir should not have been created: %v", statErr)
		}
	})

	t.Run("fchmod-on-open-fd-resists-temp-symlink-swap", func(t *testing.T) {
		outside := t.TempDir()
		victim := filepath.Join(outside, "chmod-victim.txt")
		if err := os.WriteFile(victim, []byte("secret"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(victim, 0600); err != nil {
			t.Fatal(err)
		}
		data := []byte("swap-test-payload")
		ws := &scriptedWriteStream{
			ctx: context.Background(),
			reqs: []*ateenvv1alpha.WriteFileRequest{
				{Path: "swap-target.bin", Mode: 0755, ExpectedSha256: sha256Hex(data), Chunk: data[:4]},
				{Chunk: data[4:]},
			},
			onRecv: func(idx int) error {
				if idx == 1 {
					temps := listTempFiles(t, dir)
					if len(temps) != 1 {
						t.Fatalf("expected 1 temp file, got %v", temps)
					}
					tp := filepath.Join(dir, temps[0])
					if err := os.Remove(tp); err != nil {
						t.Fatalf("Remove temp: %v", err)
					}
					if err := os.Symlink(victim, tp); err != nil {
						t.Fatalf("Symlink temp->victim: %v", err)
					}
				}
				return nil
			},
		}
		_ = svc.WriteFile(ws)
		info, err := os.Lstat(victim)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0600 {
			t.Errorf("outside victim perm = %04o, want untouched 0600", info.Mode().Perm())
		}
	})

	t.Run("non-enoent-lstat-errors-handled-explicitly", func(t *testing.T) {
		// Parent component is a regular file -> ENOTDIR from os.Lstat -> Internal.
		blocker := filepath.Join(dir, "file-as-parent")
		if err := os.WriteFile(blocker, []byte("x"), 0644); err != nil {
			t.Fatal(err)
		}
		ws := &scriptedWriteStream{
			ctx: context.Background(),
			reqs: []*ateenvv1alpha.WriteFileRequest{
				{Path: "file-as-parent/child.txt", ExpectedSha256: emptySHA256},
			},
		}
		err := svc.WriteFile(ws)
		if status.Code(err) != codes.Internal {
			t.Fatalf("WriteFile under regular-file parent: code = %v, want Internal (%v)", status.Code(err), err)
		}
		if !strings.Contains(err.Error(), "failed to stat file") {
			t.Errorf("WriteFile under regular-file parent: err = %v, want 'failed to stat file'", err)
		}
		if temps := listTempFiles(t, dir); len(temps) != 0 {
			t.Errorf("leftover temp files after ENOTDIR: %v", temps)
		}

		// Unsearchable parent directory -> EACCES from os.Lstat -> PermissionDenied.
		t.Run("unsearchable-parent", func(t *testing.T) {
			if os.Geteuid() == 0 {
				t.Skip("running as root bypasses permission checks")
			}
			noSearch := filepath.Join(dir, "no-search")
			if err := os.Mkdir(noSearch, 0755); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(noSearch, 0000); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(noSearch, 0755) })

			wsPerm := &scriptedWriteStream{
				ctx: context.Background(),
				reqs: []*ateenvv1alpha.WriteFileRequest{
					{Path: "no-search/child.txt", ExpectedSha256: emptySHA256},
				},
			}
			errPerm := svc.WriteFile(wsPerm)
			if status.Code(errPerm) != codes.PermissionDenied {
				t.Errorf("WriteFile under 0000 parent: code = %v, want PermissionDenied (%v)", status.Code(errPerm), errPerm)
			}
		})
	})
}

// TestSH6WriteFileExpectedSHA256MismatchPreservesTarget checks SH-6: a
// mismatching expected_sha256 at seek_offset == 0 returns DATA_LOSS, removes
// the sibling temp file, preserves any previous target, and leaves newly
// created parent directories intact.
func TestSH6WriteFileExpectedSHA256MismatchPreservesTarget(t *testing.T) {
	dir := t.TempDir()
	client, cleanup := setupTestFileSystemServer(t, Config{RootDirectory: dir})
	defer cleanup()

	existing := filepath.Join(dir, "target.txt")
	if err := os.WriteFile(existing, []byte("original"), 0644); err != nil {
		t.Fatal(err)
	}
	wrong := strings.Repeat("a", 64)

	t.Run("existing-target-preserved", func(t *testing.T) {
		stream, err := client.WriteFile(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.Send(&ateenvv1alpha.WriteFileRequest{
			Path:           "target.txt",
			ExpectedSha256: wrong,
			Chunk:          []byte("corrupted"),
		}); err != nil {
			t.Fatal(err)
		}
		_, err = stream.CloseAndRecv()
		if status.Code(err) != codes.DataLoss {
			t.Fatalf("code = %v, want DataLoss (%v)", status.Code(err), err)
		}
		got, err := os.ReadFile(existing)
		if err != nil || string(got) != "original" {
			t.Fatalf("target = %q, %v; want original", got, err)
		}
		if temps := listTempFiles(t, dir); len(temps) != 0 {
			t.Errorf("leftover temp files: %v", temps)
		}
	})

	t.Run("missing-target-stays-absent-parent-dir-stays", func(t *testing.T) {
		stream, err := client.WriteFile(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.Send(&ateenvv1alpha.WriteFileRequest{
			Path:           "newdir/fresh.txt",
			ExpectedSha256: wrong,
			Chunk:          []byte("corrupted"),
		}); err != nil {
			t.Fatal(err)
		}
		_, err = stream.CloseAndRecv()
		if status.Code(err) != codes.DataLoss {
			t.Fatalf("code = %v, want DataLoss (%v)", status.Code(err), err)
		}
		sub := filepath.Join(dir, "newdir")
		if info, err := os.Stat(sub); err != nil || !info.IsDir() {
			t.Errorf("parent dir should remain: %v", err)
		}
		if _, err := os.Lstat(filepath.Join(sub, "fresh.txt")); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("target should not exist: %v", err)
		}
		if temps := listTempFiles(t, sub); len(temps) != 0 {
			t.Errorf("leftover temp files: %v", temps)
		}
	})

	t.Run("temp-file-stays-0600-on-mismatch-before-unlink", func(t *testing.T) {
		svc := NewService(Config{RootDirectory: dir})
		var heldFD *os.File
		t.Cleanup(func() {
			if heldFD != nil {
				_ = heldFD.Close()
			}
		})
		ws := &scriptedWriteStream{
			ctx: context.Background(),
			reqs: []*ateenvv1alpha.WriteFileRequest{
				{Path: "mismatch-mode.bin", Mode: 0755, ExpectedSha256: wrong, Chunk: []byte("part1")},
				{Chunk: []byte("part2")},
			},
			onRecv: func(idx int) error {
				if idx == 1 {
					temps := listTempFiles(t, dir)
					if len(temps) != 1 {
						t.Fatalf("expected 1 temp file during write, got %v", temps)
					}
					var err error
					heldFD, err = os.Open(filepath.Join(dir, temps[0]))
					if err != nil {
						t.Fatalf("open temp fd: %v", err)
					}
				}
				return nil
			},
		}
		err := svc.WriteFile(ws)
		if status.Code(err) != codes.DataLoss {
			t.Fatalf("code = %v, want DataLoss (%v)", status.Code(err), err)
		}
		if heldFD == nil {
			t.Fatal("failed to capture open fd to staged temp file")
		}
		info, statErr := heldFD.Stat()
		if statErr != nil {
			t.Fatalf("Stat held fd after unlink: %v", statErr)
		}
		if info.Mode().Perm() != 0600 {
			t.Errorf("staged temp file mode on mismatch = %04o, want untouched 0600 (chmod must not run before digest compare)", info.Mode().Perm())
		}
		if temps := listTempFiles(t, dir); len(temps) != 0 {
			t.Errorf("leftover temp files after mismatch: %v", temps)
		}
	})
}

// TestSH7WriteFileEarlyCancelCleansUpTempFile checks SH-7: client cancel,
// stream errors, read-only parent directory, and rename failures clean up
// sibling temp files, preserve targets, and return the expected gRPC codes.
func TestSH7WriteFileEarlyCancelCleansUpTempFile(t *testing.T) {
	dir := t.TempDir()
	svc := NewService(Config{RootDirectory: dir})

	target := filepath.Join(dir, "keep.txt")
	if err := os.WriteFile(target, []byte("keep-me"), 0644); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name    string
		recvErr error
		want    codes.Code
	}{
		{"canceled", status.Error(codes.Canceled, "client canceled"), codes.Canceled},
		{"deadline-exceeded", status.Error(codes.DeadlineExceeded, "deadline exceeded"), codes.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ws := &scriptedWriteStream{
				ctx: context.Background(),
				reqs: []*ateenvv1alpha.WriteFileRequest{
					{Path: "keep.txt", ExpectedSha256: strings.Repeat("b", 64), Chunk: []byte("partial")},
				},
				recvErr: tc.recvErr,
			}
			err := svc.WriteFile(ws)
			if status.Code(err) != tc.want {
				t.Fatalf("code = %v, want %v (%v)", status.Code(err), tc.want, err)
			}
			if temps := listTempFiles(t, dir); len(temps) != 0 {
				t.Errorf("leftover temp files: %v", temps)
			}
			got, err := os.ReadFile(target)
			if err != nil || string(got) != "keep-me" {
				t.Errorf("target = %q, %v; want keep-me", got, err)
			}
		})
	}

	t.Run("rename-failure-cleans-temp-file", func(t *testing.T) {
		data := []byte("race-with-dir")
		ws := &scriptedWriteStream{
			ctx: context.Background(),
			reqs: []*ateenvv1alpha.WriteFileRequest{
				{Path: "raced", ExpectedSha256: sha256Hex(data), Chunk: data},
			},
			onRecv: func(idx int) error {
				if idx == 1 {
					if err := os.Mkdir(filepath.Join(dir, "raced"), 0755); err != nil {
						t.Fatal(err)
					}
				}
				return nil
			},
		}
		err := svc.WriteFile(ws)
		if status.Code(err) != codes.Internal {
			t.Fatalf("code = %v, want Internal (%v)", status.Code(err), err)
		}
		if temps := listTempFiles(t, dir); len(temps) != 0 {
			t.Errorf("leftover temp files: %v", temps)
		}
	})

	t.Run("readonly-parent-returns-permission-denied", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("running as root bypasses permission checks")
		}
		roDir := filepath.Join(dir, "ro")
		if err := os.Mkdir(roDir, 0555); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(roDir, 0755) })
		ws := &scriptedWriteStream{
			ctx: context.Background(),
			reqs: []*ateenvv1alpha.WriteFileRequest{
				{Path: "ro/file.txt", ExpectedSha256: emptySHA256},
			},
		}
		err := svc.WriteFile(ws)
		if status.Code(err) != codes.PermissionDenied {
			t.Fatalf("code = %v, want PermissionDenied (%v)", status.Code(err), err)
		}
		if temps := listTempFiles(t, roDir); len(temps) != 0 {
			t.Errorf("leftover temp files: %v", temps)
		}
	})
}

// TestSH8WriteFileSeekOffsetHashesStreamedBytesOnly checks SH-8: WriteFile
// with seek_offset > 0 hashes only the bytes streamed in that RPC, leaving
// existing prefix bytes and zero-fill bytes past EOF unhashed.
func TestSH8WriteFileSeekOffsetHashesStreamedBytesOnly(t *testing.T) {
	dir := t.TempDir()
	client, cleanup := setupTestFileSystemServer(t, Config{RootDirectory: dir})
	defer cleanup()

	p := filepath.Join(dir, "seek.bin")
	if err := os.WriteFile(p, []byte("AAAA"), 0644); err != nil {
		t.Fatal(err)
	}

	patch := []byte("BBBB")
	stream, err := client.WriteFile(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	// Seek past EOF (4 bytes of zero-fill between offset 4 and offset 8).
	if err := stream.Send(&ateenvv1alpha.WriteFileRequest{
		Path:       "seek.bin",
		SeekOffset: 8,
		Chunk:      patch,
	}); err != nil {
		t.Fatal(err)
	}
	resp, err := stream.CloseAndRecv()
	if err != nil {
		t.Fatalf("CloseAndRecv: %v", err)
	}
	if resp.GetBytesWritten() != int64(len(patch)) {
		t.Errorf("bytes_written = %d, want %d", resp.GetBytesWritten(), len(patch))
	}
	if want := sha256Hex(patch); resp.GetSha256() != want {
		t.Errorf("sha256 = %q, want streamed-only %q", resp.GetSha256(), want)
	}
	got, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	wantFile := []byte("AAAA\x00\x00\x00\x00BBBB")
	if !bytes.Equal(got, wantFile) {
		t.Errorf("file = %q, want %q", got, wantFile)
	}
}

// TestSH9WriteFileSeekOffsetExpectedSHA256 checks SH-9: WriteFile with
// seek_offset > 0 succeeds on a matching expected_sha256 and returns DATA_LOSS
// on mismatch without rolling back the in-place write.
func TestSH9WriteFileSeekOffsetExpectedSHA256(t *testing.T) {
	dir := t.TempDir()
	client, cleanup := setupTestFileSystemServer(t, Config{RootDirectory: dir})
	defer cleanup()

	p := filepath.Join(dir, "inplace.bin")
	if err := os.WriteFile(p, []byte("0123456789"), 0644); err != nil {
		t.Fatal(err)
	}

	t.Run("match", func(t *testing.T) {
		patch := []byte("ABCD")
		want := sha256Hex(patch)
		stream, err := client.WriteFile(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.Send(&ateenvv1alpha.WriteFileRequest{
			Path:           "inplace.bin",
			SeekOffset:     3,
			ExpectedSha256: want,
			Chunk:          patch,
		}); err != nil {
			t.Fatal(err)
		}
		resp, err := stream.CloseAndRecv()
		if err != nil {
			t.Fatalf("CloseAndRecv: %v", err)
		}
		if resp.GetSha256() != want {
			t.Errorf("sha256 = %q, want %q", resp.GetSha256(), want)
		}
		got, err := os.ReadFile(p)
		if err != nil || string(got) != "012ABCD789" {
			t.Errorf("file = %q, %v; want 012ABCD789", got, err)
		}
	})

	t.Run("mismatch-keeps-inplace-write", func(t *testing.T) {
		stream, err := client.WriteFile(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.Send(&ateenvv1alpha.WriteFileRequest{
			Path:           "inplace.bin",
			SeekOffset:     3,
			ExpectedSha256: strings.Repeat("0", 64),
			Chunk:          []byte("ZZZZ"),
		}); err != nil {
			t.Fatal(err)
		}
		_, err = stream.CloseAndRecv()
		if status.Code(err) != codes.DataLoss {
			t.Fatalf("code = %v, want DataLoss (%v)", status.Code(err), err)
		}
		got, err := os.ReadFile(p)
		if err != nil || string(got) != "012ZZZZ789" {
			t.Errorf("file = %q, %v; want in-place 012ZZZZ789", got, err)
		}
		if temps := listTempFiles(t, dir); len(temps) != 0 {
			t.Errorf("seek_offset > 0 should not create temp files: %v", temps)
		}
	})
}

// TestSH10WriteFileExpectedSHA256ValidationAndFirstMsgOnly checks SH-10:
// expected_sha256 is read from the first message only, malformed
// expected_sha256 and negative seek_offset fail with InvalidArgument before
// os.MkdirAll, and path errors are reported first.
func TestSH10WriteFileExpectedSHA256ValidationAndFirstMsgOnly(t *testing.T) {
	dir := t.TempDir()
	client, cleanup := setupTestFileSystemServer(t, Config{RootDirectory: dir})
	defer cleanup()

	t.Run("subsequent-message-expected-sha256-ignored", func(t *testing.T) {
		data := []byte("hello world")
		want := sha256Hex(data)
		stream, err := client.WriteFile(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.Send(&ateenvv1alpha.WriteFileRequest{
			Path:           "first-only.txt",
			ExpectedSha256: want,
			Chunk:          data[:5],
		}); err != nil {
			t.Fatal(err)
		}
		if err := stream.Send(&ateenvv1alpha.WriteFileRequest{
			ExpectedSha256: "NOT-VALID-HEX",
			Chunk:          data[5:],
		}); err != nil {
			t.Fatal(err)
		}
		resp, err := stream.CloseAndRecv()
		if err != nil {
			t.Fatalf("CloseAndRecv: %v", err)
		}
		if resp.GetSha256() != want {
			t.Errorf("sha256 = %q, want %q", resp.GetSha256(), want)
		}
	})

	badDigests := []struct {
		name string
		val  string
	}{
		{"uppercase", strings.Repeat("A", 64)},
		{"mixed-case", "E3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"},
		{"short", strings.Repeat("a", 63)},
		{"long", strings.Repeat("a", 65)},
		{"prefix", "sha256:" + emptySHA256},
		{"non-hex", strings.Repeat("g", 64)},
		{"whitespace", emptySHA256[:63] + " "},
	}
	for _, tc := range badDigests {
		t.Run("malformed-"+tc.name, func(t *testing.T) {
			sub := "no-mkdir-" + tc.name
			stream, err := client.WriteFile(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if err := stream.Send(&ateenvv1alpha.WriteFileRequest{
				Path:           filepath.Join(sub, "f.txt"),
				ExpectedSha256: tc.val,
				Chunk:          []byte("x"),
			}); err != nil && !errors.Is(err, io.EOF) {
				t.Fatal(err)
			}
			_, err = stream.CloseAndRecv()
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("code = %v, want InvalidArgument (%v)", status.Code(err), err)
			}
			if _, statErr := os.Lstat(filepath.Join(dir, sub)); !errors.Is(statErr, os.ErrNotExist) {
				t.Errorf("parent dir %q should not have been created: %v", sub, statErr)
			}
		})
	}

	t.Run("negative-seek-before-mkdir", func(t *testing.T) {
		stream, err := client.WriteFile(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.Send(&ateenvv1alpha.WriteFileRequest{
			Path:       "neg-seek-dir/f.txt",
			SeekOffset: -1,
			Chunk:      []byte("x"),
		}); err != nil && !errors.Is(err, io.EOF) {
			t.Fatal(err)
		}
		_, err = stream.CloseAndRecv()
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("code = %v, want InvalidArgument (%v)", status.Code(err), err)
		}
		if _, statErr := os.Lstat(filepath.Join(dir, "neg-seek-dir")); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("parent dir should not have been created: %v", statErr)
		}
	})

	t.Run("path-errors-before-seek-and-sha256", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			path    string
			want    codes.Code
			wantMsg string
		}{
			{"empty-path", "", codes.InvalidArgument, "file path cannot be empty"},
			{"outside-root", "../escape/f.txt", codes.PermissionDenied, "outside sandbox root directory"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				stream, err := client.WriteFile(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				if err := stream.Send(&ateenvv1alpha.WriteFileRequest{
					Path:           tc.path,
					SeekOffset:     -5,
					ExpectedSha256: "BAD",
				}); err != nil && !errors.Is(err, io.EOF) {
					t.Fatal(err)
				}
				_, err = stream.CloseAndRecv()
				if status.Code(err) != tc.want {
					t.Fatalf("code = %v, want %v (%v)", status.Code(err), tc.want, err)
				}
				if !strings.Contains(err.Error(), tc.wantMsg) {
					t.Errorf("err = %q, want substring %q", err.Error(), tc.wantMsg)
				}
			})
		}
	})

	t.Run("negative-seek-before-malformed-sha256", func(t *testing.T) {
		stream, err := client.WriteFile(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.Send(&ateenvv1alpha.WriteFileRequest{
			Path:           "order-check/f.txt",
			SeekOffset:     -1,
			ExpectedSha256: "BAD",
		}); err != nil && !errors.Is(err, io.EOF) {
			t.Fatal(err)
		}
		_, err = stream.CloseAndRecv()
		if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "seek_offset cannot be negative") {
			t.Fatalf("err = %v, want InvalidArgument(seek_offset cannot be negative)", err)
		}
	})

	t.Run("empty-chunk1-sha256-ignores-mismatching-chunk2-sha256", func(t *testing.T) {
		data := []byte("chunk2-expected-ignored")
		stream, err := client.WriteFile(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.Send(&ateenvv1alpha.WriteFileRequest{
			Path:  "empty-c1-sha.txt",
			Chunk: data[:6],
		}); err != nil {
			t.Fatal(err)
		}
		if err := stream.Send(&ateenvv1alpha.WriteFileRequest{
			ExpectedSha256: strings.Repeat("f", 64),
			Chunk:          data[6:],
		}); err != nil {
			t.Fatal(err)
		}
		resp, err := stream.CloseAndRecv()
		if err != nil {
			t.Fatalf("CloseAndRecv: %v", err)
		}
		if want := sha256Hex(data); resp.GetSha256() != want {
			t.Errorf("sha256 = %q, want %q", resp.GetSha256(), want)
		}
	})
}
