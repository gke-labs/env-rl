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
	"time"

	"github.com/agent-substrate/env/guest"
	"github.com/agent-substrate/env/internal/unknownfields"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

// legacyWriteReqDescriptor returns a WriteFileRequest descriptor that omits
// field 5 (expected_sha256) so unknownfields.StreamServerInterceptor rejects
// requests carrying field 5 just like a guest built before file_sha256.
func legacyWriteReqDescriptor(t *testing.T) protoreflect.MessageDescriptor {
	t.Helper()
	fdp := proto.Clone(protodesc.ToFileDescriptorProto((&ateenvv1alpha.WriteFileRequest{}).ProtoReflect().Descriptor().ParentFile())).(*descriptorpb.FileDescriptorProto)
	for _, msg := range fdp.MessageType {
		if msg.GetName() != "WriteFileRequest" {
			continue
		}
		var kept []*descriptorpb.FieldDescriptorProto
		for _, f := range msg.Field {
			if f.GetNumber() != 5 {
				kept = append(kept, f)
			}
		}
		msg.Field = kept
	}
	fd, err := protodesc.NewFile(fdp, protoregistry.GlobalFiles)
	if err != nil {
		t.Fatalf("protodesc.NewFile: %v", err)
	}
	md := fd.Messages().ByName("WriteFileRequest")
	if md == nil {
		t.Fatal("WriteFileRequest descriptor not found")
	}
	return md
}

// legacyFileSystemGuest simulates an older guest built with
// unknownfields.StreamServerInterceptor and a WriteFileRequest descriptor that
// does not know field 5 (expected_sha256), returning empty sha256 on ReadFile
// and WriteFile.
type legacyFileSystemGuest struct {
	writeReqDesc protoreflect.MessageDescriptor
	data         []byte
}

func (g *legacyFileSystemGuest) register(s *grpc.Server) {
	s.RegisterService(&grpc.ServiceDesc{
		ServiceName: ateenvv1alpha.FileSystemService_ServiceDesc.ServiceName,
		HandlerType: (*any)(nil),
		Streams: []grpc.StreamDesc{
			{
				StreamName:    "ReadFile",
				ServerStreams: true,
				Handler: func(_ any, stream grpc.ServerStream) error {
					var req ateenvv1alpha.ReadFileRequest
					if err := stream.RecvMsg(&req); err != nil {
						return err
					}
					if len(g.data) > 0 {
						return stream.SendMsg(&ateenvv1alpha.ReadFileResponse{Chunk: g.data})
					}
					return nil
				},
			},
			{
				StreamName:    "WriteFile",
				ClientStreams: true,
				Handler: func(_ any, stream grpc.ServerStream) error {
					chunkField := g.writeReqDesc.Fields().ByNumber(4)
					var buf bytes.Buffer
					for {
						msg := dynamicpb.NewMessage(g.writeReqDesc)
						err := stream.RecvMsg(msg)
						if errors.Is(err, io.EOF) {
							g.data = buf.Bytes()
							return stream.SendMsg(&ateenvv1alpha.WriteFileResponse{
								BytesWritten: int64(buf.Len()),
							})
						}
						if err != nil {
							return err
						}
						buf.Write(msg.Get(chunkField).Bytes())
					}
				},
			},
		},
	}, g)
}

// gatedRelayGuest verifies unbuffered streaming and unknown response field
// passthrough on ReadFileResponse and WriteFileResponse.
type gatedRelayGuest struct {
	ateenvv1alpha.UnimplementedFileSystemServiceServer
	writeChunk1Seen chan struct{}
	allowReadChunk2 chan struct{}
	unknownFieldRaw []byte
}

func (g *gatedRelayGuest) WriteFile(stream grpc.ClientStreamingServer[ateenvv1alpha.WriteFileRequest, ateenvv1alpha.WriteFileResponse]) error {
	var total int64
	chunks := 0
	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			resp := &ateenvv1alpha.WriteFileResponse{BytesWritten: total}
			resp.ProtoReflect().SetUnknown(g.unknownFieldRaw)
			return stream.SendAndClose(resp)
		}
		if err != nil {
			return err
		}
		total += int64(len(req.GetChunk()))
		chunks++
		if chunks == 1 {
			close(g.writeChunk1Seen)
		}
	}
}

func (g *gatedRelayGuest) ReadFile(_ *ateenvv1alpha.ReadFileRequest, stream grpc.ServerStreamingServer[ateenvv1alpha.ReadFileResponse]) error {
	if err := stream.Send(&ateenvv1alpha.ReadFileResponse{Chunk: []byte("chunk-1")}); err != nil {
		return err
	}
	select {
	case <-g.allowReadChunk2:
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
	resp2 := &ateenvv1alpha.ReadFileResponse{Chunk: []byte("chunk-2")}
	resp2.ProtoReflect().SetUnknown(g.unknownFieldRaw)
	return stream.Send(resp2)
}

func extractUnknownStringField(raw []byte, wantNum protowire.Number) (string, bool) {
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return "", false
		}
		raw = raw[n:]
		if num == wantNum && typ == protowire.BytesType {
			val, m := protowire.ConsumeString(raw)
			if m < 0 {
				return "", false
			}
			return val, true
		}
		m := protowire.ConsumeFieldValue(num, typ, raw)
		if m < 0 {
			return "", false
		}
		raw = raw[m:]
	}
	return "", false
}

// TestSH11ProxyForwardsFileSHA256AndDataLoss checks SH-11: internal/apiservice
// proxies ReadFile and WriteFile unbuffered, forwarding sha256,
// expected_sha256, DATA_LOSS, and unknown response fields unchanged, and relays
// an older guest's unknownfields InvalidArgument ("carries field numbers") for
// expected_sha256 while allowing ReadFile and unverified WriteFile with
// sha256 == "".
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

	// 2. Older guest with real unknownfields.StreamServerInterceptor rejecting
	// field 5 with InvalidArgument ("carries field numbers 5 that this server does not know").
	legacyServer := grpc.NewServer(grpc.StreamInterceptor(unknownfields.StreamServerInterceptor()))
	legacyFS := &legacyFileSystemGuest{writeReqDesc: legacyWriteReqDescriptor(t)}
	legacyFS.register(legacyServer)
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
	if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "carries field numbers 5 that this server does not know") {
		t.Fatalf("old guest expected_sha256 err = %v, want InvalidArgument(carries field numbers 5 that this server does not know)", err)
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

	// 3. Unbuffered streaming + unknown response field relay (field 99).
	var unknownField99 []byte
	unknownField99 = protowire.AppendTag(unknownField99, 99, protowire.BytesType)
	unknownField99 = protowire.AppendString(unknownField99, "future-field-99")

	gatedServer := grpc.NewServer()
	gated := &gatedRelayGuest{
		writeChunk1Seen: make(chan struct{}),
		allowReadChunk2: make(chan struct{}),
		unknownFieldRaw: unknownField99,
	}
	ateenvv1alpha.RegisterFileSystemServiceServer(gatedServer, gated)
	t.Cleanup(gatedServer.Stop)

	if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id: "sha-gated",
	}); err != nil {
		t.Fatalf("CreateEnvironment(sha-gated): %v", err)
	}
	te.router.Register("sha-gated", gatedServer)
	gatedCtx := metadata.AppendToOutgoingContext(ctx, "x-env-id", "sha-gated", "x-env-atespace", "default")

	// WriteFile: chunk 1 must reach the guest before chunk 2 is sent, and
	// unknown field 99 on WriteFileResponse must be relayed unchanged.
	wGate, err := te.fsClient.WriteFile(gatedCtx)
	if err != nil {
		t.Fatalf("WriteFile(gated): %v", err)
	}
	if err := wGate.Send(&ateenvv1alpha.WriteFileRequest{Path: "stream.bin", Chunk: []byte("part1")}); err != nil {
		t.Fatalf("Send(part1): %v", err)
	}
	select {
	case <-gated.writeChunk1Seen:
	case <-time.After(5 * time.Second):
		t.Fatal("WriteFile proxy buffered chunk 1 instead of forwarding before chunk 2")
	}
	if err := wGate.Send(&ateenvv1alpha.WriteFileRequest{Chunk: []byte("part2")}); err != nil {
		t.Fatalf("Send(part2): %v", err)
	}
	wGateResp, err := wGate.CloseAndRecv()
	if err != nil {
		t.Fatalf("CloseAndRecv(gated): %v", err)
	}
	if got, ok := extractUnknownStringField(wGateResp.ProtoReflect().GetUnknown(), 99); !ok || got != "future-field-99" {
		t.Errorf("WriteFileResponse unknown field 99 = (%q, %v), want (%q, true)", got, ok, "future-field-99")
	}

	// ReadFile: chunk 1 must reach the client before the guest sends chunk 2,
	// and unknown field 99 on ReadFileResponse must be relayed unchanged.
	rGateCtx, rGateCancel := context.WithTimeout(gatedCtx, 5*time.Second)
	defer rGateCancel()
	rGate, err := te.fsClient.ReadFile(rGateCtx, &ateenvv1alpha.ReadFileRequest{Path: "stream.bin"})
	if err != nil {
		t.Fatalf("ReadFile(gated): %v", err)
	}
	msg1, err := rGate.Recv()
	if err != nil {
		t.Fatalf("ReadFile(gated) Recv 1: %v", err)
	}
	if string(msg1.GetChunk()) != "chunk-1" {
		t.Errorf("ReadFile chunk 1 = %q, want %q", msg1.GetChunk(), "chunk-1")
	}
	close(gated.allowReadChunk2)
	msg2, err := rGate.Recv()
	if err != nil {
		t.Fatalf("ReadFile(gated) Recv 2: %v", err)
	}
	if string(msg2.GetChunk()) != "chunk-2" {
		t.Errorf("ReadFile chunk 2 = %q, want %q", msg2.GetChunk(), "chunk-2")
	}
	if got, ok := extractUnknownStringField(msg2.ProtoReflect().GetUnknown(), 99); !ok || got != "future-field-99" {
		t.Errorf("ReadFileResponse unknown field 99 = (%q, %v), want (%q, true)", got, ok, "future-field-99")
	}
	if _, err := rGate.Recv(); !errors.Is(err, io.EOF) {
		t.Errorf("ReadFile(gated) final Recv = %v, want io.EOF", err)
	}
}
