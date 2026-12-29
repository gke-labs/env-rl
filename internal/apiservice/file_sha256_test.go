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

package apiservice_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/agent-substrate/env/guest"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// legacyFileSystemGuest simulates an older guest built with unknownfields that
// rejects WriteFileRequest field 5 (expected_sha256) with InvalidArgument
// ("carries field numbers") and returns empty sha256 on ReadFile and WriteFile.
type legacyFileSystemGuest struct {
	ateenvv1alpha.UnimplementedFileSystemServiceServer
	data []byte
}

func (g *legacyFileSystemGuest) ReadFile(_ *ateenvv1alpha.ReadFileRequest, stream grpc.ServerStreamingServer[ateenvv1alpha.ReadFileResponse]) error {
	if len(g.data) > 0 {
		return stream.Send(&ateenvv1alpha.ReadFileResponse{Chunk: g.data})
	}
	return nil
}

func (g *legacyFileSystemGuest) WriteFile(stream grpc.ClientStreamingServer[ateenvv1alpha.WriteFileRequest, ateenvv1alpha.WriteFileResponse]) error {
	var buf bytes.Buffer
	first := true
	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			g.data = buf.Bytes()
			return stream.SendAndClose(&ateenvv1alpha.WriteFileResponse{BytesWritten: int64(buf.Len())})
		}
		if err != nil {
			return err
		}
		if first && req.GetExpectedSha256() != "" {
			return status.Error(codes.InvalidArgument, "WriteFileRequest carries field numbers [5] that this server does not recognize")
		}
		first = false
		buf.Write(req.GetChunk())
	}
}

// TestSH11ProxyForwardsFileSHA256AndDataLoss checks SH-11: internal/apiservice
// proxies ReadFile and WriteFile forwarding sha256, expected_sha256, and
// DATA_LOSS unchanged, and relays an older guest's InvalidArgument ("carries
// field numbers") for expected_sha256 while allowing ReadFile and unverified
// WriteFile with sha256 == "".
func TestSH11ProxyForwardsFileSHA256AndDataLoss(t *testing.T) {
	te := newFullTestEnv(t)
	ctx := context.Background()

	// 1. Real guest with SHA-256 support.
	workDir := t.TempDir()
	grpcGuestServer, cleanup, err := guest.NewServer(guest.Config{
		Workspace:        workDir,
		EnableProcess:    true,
		EnableFileSystem: true,
	})
	if err != nil {
		t.Fatalf("guest.NewServer: %v", err)
	}
	t.Cleanup(cleanup)

	if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id: "sha-new",
	}); err != nil {
		t.Fatalf("CreateEnvironment(sha-new): %v", err)
	}
	te.router.Register("sha-new", grpcGuestServer)
	newCtx := metadata.AppendToOutgoingContext(ctx, "x-env-id", "sha-new", "x-env-atespace", "default")

	payload := []byte("proxied sha256 payload")
	sum := sha256.Sum256(payload)
	wantDigest := hex.EncodeToString(sum[:])

	// Verified WriteFile succeeds and returns sha256.
	ws, err := te.fsClient.WriteFile(newCtx)
	if err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if err := ws.Send(&ateenvv1alpha.WriteFileRequest{
		Path:           "verified.txt",
		ExpectedSha256: wantDigest,
		Chunk:          payload,
	}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	wresp, err := ws.CloseAndRecv()
	if err != nil {
		t.Fatalf("CloseAndRecv: %v", err)
	}
	if wresp.GetSha256() != wantDigest || wresp.GetBytesWritten() != int64(len(payload)) {
		t.Errorf("WriteFile resp = %+v, want bytes=%d sha256=%s", wresp, len(payload), wantDigest)
	}

	// ReadFile forwards data chunk (sha256 == "") + trailing sha256 message.
	rs, err := te.fsClient.ReadFile(newCtx, &ateenvv1alpha.ReadFileRequest{Path: "verified.txt"})
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	var readMsgs []*ateenvv1alpha.ReadFileResponse
	for {
		msg, err := rs.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("ReadFile Recv: %v", err)
		}
		readMsgs = append(readMsgs, msg)
	}
	if len(readMsgs) < 2 {
		t.Fatalf("ReadFile got %d messages, want at least 2", len(readMsgs))
	}
	var gotBytes []byte
	for _, m := range readMsgs[:len(readMsgs)-1] {
		if m.GetSha256() != "" {
			t.Errorf("data chunk carried sha256=%q, want empty", m.GetSha256())
		}
		gotBytes = append(gotBytes, m.GetChunk()...)
	}
	last := readMsgs[len(readMsgs)-1]
	if len(last.GetChunk()) != 0 || last.GetSha256() != wantDigest {
		t.Errorf("trailing message = (chunk=%d, sha256=%q), want (0, %q)", len(last.GetChunk()), last.GetSha256(), wantDigest)
	}
	if !bytes.Equal(gotBytes, payload) {
		t.Errorf("read payload = %q, want %q", gotBytes, payload)
	}

	// Mismatching expected_sha256 forwards DATA_LOSS unchanged.
	wsBad, err := te.fsClient.WriteFile(newCtx)
	if err != nil {
		t.Fatalf("WriteFile(bad): %v", err)
	}
	if err := wsBad.Send(&ateenvv1alpha.WriteFileRequest{
		Path:           "verified.txt",
		ExpectedSha256: strings.Repeat("0", 64),
		Chunk:          []byte("corrupted"),
	}); err != nil {
		t.Fatalf("Send(bad): %v", err)
	}
	_, err = wsBad.CloseAndRecv()
	if status.Code(err) != codes.DataLoss {
		t.Fatalf("mismatch code = %v, want DataLoss (%v)", status.Code(err), err)
	}

	// 2. Older guest rejecting field 5 with InvalidArgument ("carries field numbers").
	legacyServer := grpc.NewServer()
	legacyFS := &legacyFileSystemGuest{}
	ateenvv1alpha.RegisterFileSystemServiceServer(legacyServer, legacyFS)
	t.Cleanup(legacyServer.Stop)

	if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id: "sha-old",
	}); err != nil {
		t.Fatalf("CreateEnvironment(sha-old): %v", err)
	}
	te.router.Register("sha-old", legacyServer)
	oldCtx := metadata.AppendToOutgoingContext(ctx, "x-env-id", "sha-old", "x-env-atespace", "default")

	wsOldReject, err := te.fsClient.WriteFile(oldCtx)
	if err != nil {
		t.Fatalf("WriteFile(old reject): %v", err)
	}
	if err := wsOldReject.Send(&ateenvv1alpha.WriteFileRequest{
		Path:           "legacy.txt",
		ExpectedSha256: wantDigest,
		Chunk:          payload,
	}); err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("Send(old reject): %v", err)
	}
	_, err = wsOldReject.CloseAndRecv()
	if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "carries field numbers") {
		t.Fatalf("old guest expected_sha256 err = %v, want InvalidArgument(carries field numbers)", err)
	}

	// Unverified WriteFile and ReadFile succeed on older guest with sha256 == "".
	wsOldOK, err := te.fsClient.WriteFile(oldCtx)
	if err != nil {
		t.Fatalf("WriteFile(old ok): %v", err)
	}
	if err := wsOldOK.Send(&ateenvv1alpha.WriteFileRequest{
		Path:  "legacy.txt",
		Chunk: payload,
	}); err != nil {
		t.Fatalf("Send(old ok): %v", err)
	}
	oldWResp, err := wsOldOK.CloseAndRecv()
	if err != nil {
		t.Fatalf("CloseAndRecv(old ok): %v", err)
	}
	if oldWResp.GetSha256() != "" {
		t.Errorf("old guest WriteFile sha256 = %q, want empty", oldWResp.GetSha256())
	}

	rsOld, err := te.fsClient.ReadFile(oldCtx, &ateenvv1alpha.ReadFileRequest{Path: "legacy.txt"})
	if err != nil {
		t.Fatalf("ReadFile(old): %v", err)
	}
	var oldGot []byte
	for {
		msg, err := rsOld.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("ReadFile(old) Recv: %v", err)
		}
		if msg.GetSha256() != "" {
			t.Errorf("old guest ReadFile sha256 = %q, want empty", msg.GetSha256())
		}
		oldGot = append(oldGot, msg.GetChunk()...)
	}
	if !bytes.Equal(oldGot, payload) {
		t.Errorf("old guest ReadFile = %q, want %q", oldGot, payload)
	}
}
