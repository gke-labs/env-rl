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
	"errors"
	"fmt"
	"io/fs"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	ateenvv1alpha "github.com/gke-labs/env-rl/proto/ateenv/v1alpha"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"pgregory.net/rapid"
)

// stagingFiles returns every path under dir whose base name starts with
// ".sha256-".
func stagingFiles(dir string) ([]string, error) {
	var out []string
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if strings.HasPrefix(d.Name(), ".sha256-") {
			out = append(out, p)
		}
		return nil
	})
	return out, err
}

// drawChunks splits payload at drawn cut points or into fixed-size pieces of
// 1, 7, 4096 or 65536 bytes (at most 4096 pieces). Repeated cut points and the
// optional leading and trailing pieces produce empty chunks.
func drawChunks(rt *rapid.T, payload []byte, label string) [][]byte {
	var chunks [][]byte
	if rapid.Bool().Draw(rt, label+"-leading-empty") {
		chunks = append(chunks, nil)
	}
	step := rapid.SampledFrom([]int{0, 1, 7, 4096, 65536}).Draw(rt, label+"-step")
	if step > 0 && len(payload) > 0 && len(payload)/step <= 4096 {
		chunks = slices.AppendSeq(chunks, slices.Chunk(payload, step))
	} else {
		cuts := rapid.SliceOfN(rapid.IntRange(0, len(payload)), 0, 8).Draw(rt, label+"-cuts")
		slices.Sort(cuts)
		prev := 0
		for _, c := range cuts {
			chunks = append(chunks, payload[prev:c])
			prev = c
		}
		chunks = append(chunks, payload[prev:])
	}
	if rapid.Bool().Draw(rt, label+"-trailing-empty") {
		chunks = append(chunks, nil)
	}
	return chunks
}

// writeRequests returns one WriteFileRequest per chunk, with the fields of
// first set on the first message only.
func writeRequests(first *ateenvv1alpha.WriteFileRequest, chunks [][]byte) []*ateenvv1alpha.WriteFileRequest {
	reqs := make([]*ateenvv1alpha.WriteFileRequest, len(chunks))
	for i, c := range chunks {
		reqs[i] = &ateenvv1alpha.WriteFileRequest{Chunk: c}
	}
	reqs[0].Path = first.GetPath()
	reqs[0].Mode = first.GetMode()
	reqs[0].SeekOffset = first.GetSeekOffset()
	reqs[0].ExpectedSha256 = first.GetExpectedSha256()
	return reqs
}

// wrongSHA256 returns a valid lowercase hex digest that differs from data's.
func wrongSHA256(data []byte) string {
	d := []byte(sha256Hex(data))
	if d[0] == '0' {
		d[0] = '1'
	} else {
		d[0] = '0'
	}
	return string(d)
}

// readFileMessages runs ReadFile on svc and returns every message it sent.
// failingReadStream copies each chunk, so the reused read buffer cannot hide
// aliasing bugs.
func readFileMessages(svc *Service, path string) ([]*ateenvv1alpha.ReadFileResponse, error) {
	rs := &failingReadStream{ctx: context.Background(), failAfter: math.MaxInt}
	err := svc.ReadFile(&ateenvv1alpha.ReadFileRequest{Path: path}, rs)
	return rs.sent, err
}

// joinReadMessages checks the SH-1 shape of msgs (non-empty data chunks with
// sha256 == "", then exactly one empty-chunk message carrying the digest of
// the joined bytes) and returns the joined bytes.
func joinReadMessages(msgs []*ateenvv1alpha.ReadFileResponse) ([]byte, error) {
	if len(msgs) == 0 {
		return nil, errors.New("no messages")
	}
	var got []byte
	for i, m := range msgs[:len(msgs)-1] {
		if len(m.GetChunk()) == 0 {
			return nil, fmt.Errorf("message %d of %d has an empty chunk", i, len(msgs))
		}
		if m.GetSha256() != "" {
			return nil, fmt.Errorf("data message %d carries sha256 %q", i, m.GetSha256())
		}
		got = append(got, m.GetChunk()...)
	}
	last := msgs[len(msgs)-1]
	if len(last.GetChunk()) != 0 {
		return nil, fmt.Errorf("last message has a %d-byte chunk", len(last.GetChunk()))
	}
	if want := sha256Hex(got); last.GetSha256() != want {
		return nil, fmt.Errorf("trailing sha256 = %q, want %q", last.GetSha256(), want)
	}
	return got, nil
}

// drawSH17Payload draws a payload of 0 to 1 MiB.
func drawSH17Payload(rt *rapid.T) []byte {
	size := rapid.OneOf(rapid.IntRange(0, 64), rapid.IntRange(65, 4096), rapid.IntRange(4097, 1<<20)).Draw(rt, "size")
	return drawSeededBytes(rt, size)
}

// drawSeededBytes returns size bytes filled from a drawn seed, so large
// payloads generate fast.
func drawSeededBytes(rt *rapid.T, size int) []byte {
	var seed [32]byte
	s := rapid.Uint64().Draw(rt, "seed")
	for i := range 8 {
		seed[i] = byte(s >> (8 * i))
	}
	payload := make([]byte, size)
	_, _ = rand.NewChaCha8(seed).Read(payload)
	return payload
}

// drawReadBufferSize draws a ReadBufferSize in [max(1, ceil(n/65536)), 3n+1],
// favoring sizes near n and near powers of two. The lower bound is 1 up to
// n == 65536 and keeps one ReadFile at no more than 65536 data messages above.
func drawReadBufferSize(rt *rapid.T, n int) int {
	lo := max(1, (n+65535)/65536)
	hi := 3*n + 1
	var specials []int
	for _, c := range []int{lo, n - 1, n, n + 1, hi, 4095, 4096, 4097, 65535, 65536, 65537} {
		if c >= lo && c <= hi {
			specials = append(specials, c)
		}
	}
	if rapid.Bool().Draw(rt, "buf-special") {
		return rapid.SampledFrom(specials).Draw(rt, "buf")
	}
	return rapid.IntRange(lo, hi).Draw(rt, "buf")
}

// applyWriteAt is the byte-slice model of WriteFile at off: offset 0 replaces
// the file, and a positive offset overwrites in place and zero-fills any gap
// past the end. An empty write at a positive offset leaves the length alone.
func applyWriteAt(model []byte, off int, data []byte) []byte {
	if off == 0 {
		return slices.Clone(data)
	}
	out := slices.Clone(model)
	if len(data) == 0 {
		return out
	}
	if end := off + len(data); len(out) < end {
		out = append(out, make([]byte, end-len(out))...)
	}
	copy(out[off:], data)
	return out
}

// drawOffset draws a seek offset for a file of length n: n-1, n, n+1, inside
// the file, or anywhere in [lo, n+64], and at least lo.
func drawOffset(rt *rapid.T, n, lo int) int {
	var off int
	switch rapid.SampledFrom([]string{"eof-1", "eof", "eof+1", "inside", "random"}).Draw(rt, "offset-kind") {
	case "inside":
		off = rapid.IntRange(lo, max(lo, n-1)).Draw(rt, "offset")
	case "eof-1":
		off = n - 1
	case "eof":
		off = n
	case "eof+1":
		off = n + 1
	default:
		off = rapid.IntRange(lo, n+64).Draw(rt, "offset")
	}
	return max(off, lo)
}

// assertReadFile reads path through a service with a drawn ReadBufferSize and
// checks the SH-17 read shape and bytes.
func assertReadFile(rt *rapid.T, dir, path string, want []byte) {
	bufSize := drawReadBufferSize(rt, len(want))
	msgs, err := readFileMessages(NewService(Config{RootDirectory: dir, ReadBufferSize: bufSize}), path)
	if err != nil {
		rt.Fatalf("ReadFile(buf=%d): %v", bufSize, err)
	}
	got, err := joinReadMessages(msgs)
	if err != nil {
		rt.Fatalf("ReadFile(buf=%d): %v", bufSize, err)
	}
	if !bytes.Equal(got, want) {
		rt.Fatalf("ReadFile(buf=%d) returned %d bytes, want %d", bufSize, len(got), len(want))
	}
}

// TestSH17ChunkingDigestProperty checks SH-17: for any payload of 0 to 1 MiB
// and any chunking (including empty chunks), WriteFile in plain, staged and
// seek_offset modes returns BytesWritten == len(payload) and the
// crypto/sha256 digest of the payload, the file matches the byte-slice model,
// and ReadFile with any ReadBufferSize returns data chunks that join to the
// file followed by exactly one empty-chunk message carrying its digest.
// expected_sha256 is always the payload's digest here. TestSH17SeekOffsetModel
// covers mismatches and staging cleanup.
func TestSH17ChunkingDigestProperty(t *testing.T) {
	base := t.TempDir()
	rapid.Check(t, func(rt *rapid.T) {
		dir, err := os.MkdirTemp(base, "sh17-")
		if err != nil {
			rt.Fatal(err)
		}
		defer os.RemoveAll(dir)
		svc := NewService(Config{RootDirectory: dir})

		payload := drawSH17Payload(rt)
		chunks := drawChunks(rt, payload, "chunks")
		mode := rapid.SampledFrom([]string{"plain", "staged", "seek"}).Draw(rt, "write-mode")
		path := rapid.SampledFrom([]string{"f.bin", "d/e/f.bin"}).Draw(rt, "path")
		var model []byte
		if rapid.Bool().Draw(rt, "has-existing") {
			// Favor an existing file longer than the payload, so replacing it
			// must truncate and an interior seek write must keep its tail.
			n := len(payload)
			existingLen := rapid.OneOf(rapid.IntRange(0, 256), rapid.Just(n+1), rapid.IntRange(n+1, n+128)).Draw(rt, "existing-len")
			existing := drawSeededBytes(rt, existingLen)
			if err := os.MkdirAll(filepath.Dir(filepath.Join(dir, path)), 0o755); err != nil {
				rt.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, path), existing, 0o644); err != nil {
				rt.Fatal(err)
			}
			model = existing
		}

		first := &ateenvv1alpha.WriteFileRequest{Path: path}
		off := 0
		switch mode {
		case "staged":
			first.ExpectedSha256 = sha256Hex(payload)
		case "seek":
			off = drawOffset(rt, len(model), 1)
			first.SeekOffset = int64(off)
			if rapid.Bool().Draw(rt, "seek-expected") {
				first.ExpectedSha256 = sha256Hex(payload)
			}
		}
		model = applyWriteAt(model, off, payload)

		ws := &scriptedWriteStream{ctx: context.Background(), reqs: writeRequests(first, chunks)}
		if err := svc.WriteFile(ws); err != nil {
			rt.Fatalf("WriteFile(%s): %v", mode, err)
		}
		if got := ws.resp.GetBytesWritten(); got != int64(len(payload)) {
			rt.Fatalf("BytesWritten = %d, want %d", got, len(payload))
		}
		if got, want := ws.resp.GetSha256(), sha256Hex(payload); got != want {
			rt.Fatalf("sha256 = %s, want %s", got, want)
		}
		got, err := os.ReadFile(filepath.Join(dir, path))
		if err != nil {
			rt.Fatal(err)
		}
		if !bytes.Equal(got, model) {
			rt.Fatalf("file holds %d bytes, want the %d-byte model", len(got), len(model))
		}
		assertReadFile(rt, dir, path, model)
	})
}

// TestSH17SeekOffsetModel checks SH-17 (with SH-6 and SH-9): any sequence of
// WriteFile calls at offsets around the end of the file leaves the file equal
// to a byte-slice model. Offset 0 truncates, a positive offset zero-fills past
// the end, an empty write at a positive offset keeps the length, a mismatching
// expected_sha256 at offset 0 leaves the file alone, and one at a positive
// offset returns DATA_LOSS after writing in place. One write in about 30 is
// 65537 to 70000 bytes, so writes and reads cross 64 KiB.
func TestSH17SeekOffsetModel(t *testing.T) {
	base := t.TempDir()
	rapid.Check(t, func(rt *rapid.T) {
		dir, err := os.MkdirTemp(base, "sh17-seek-")
		if err != nil {
			rt.Fatal(err)
		}
		defer os.RemoveAll(dir)
		svc := NewService(Config{RootDirectory: dir})
		target := filepath.Join(dir, "f.bin")
		var model []byte
		exists := false

		rt.Repeat(map[string]func(*rapid.T){
			"write": func(rt *rapid.T) {
				var data []byte
				if rapid.IntRange(0, 49).Draw(rt, "large") == 49 {
					data = drawSeededBytes(rt, rapid.IntRange(65537, 70000).Draw(rt, "large-size"))
				} else {
					data = rapid.SliceOfN(rapid.Byte(), 0, 300).Draw(rt, "data")
				}
				chunks := drawChunks(rt, data, "chunks")
				off := 0
				if !rapid.Bool().Draw(rt, "offset-zero") {
					off = drawOffset(rt, len(model), 0)
				}
				expected := rapid.SampledFrom([]string{"none", "match", "mismatch"}).Draw(rt, "expected")
				first := &ateenvv1alpha.WriteFileRequest{Path: "f.bin", SeekOffset: int64(off)}
				switch expected {
				case "match":
					first.ExpectedSha256 = sha256Hex(data)
				case "mismatch":
					first.ExpectedSha256 = wrongSHA256(data)
				}
				ws := &scriptedWriteStream{ctx: context.Background(), reqs: writeRequests(first, chunks)}
				err := svc.WriteFile(ws)
				if expected == "mismatch" {
					if status.Code(err) != codes.DataLoss {
						rt.Fatalf("WriteFile(off=%d, mismatch) code = %v, want DataLoss (%v)", off, status.Code(err), err)
					}
					if off == 0 {
						return
					}
				} else {
					if err != nil {
						rt.Fatalf("WriteFile(off=%d): %v", off, err)
					}
					if ws.resp.GetBytesWritten() != int64(len(data)) || ws.resp.GetSha256() != sha256Hex(data) {
						rt.Fatalf("resp = %+v, want bytes=%d sha256=%s", ws.resp, len(data), sha256Hex(data))
					}
				}
				model = applyWriteAt(model, off, data)
				exists = true
			},
			"read": func(rt *rapid.T) {
				if !exists {
					rt.Skip("no file yet")
				}
				assertReadFile(rt, dir, "f.bin", model)
			},
			"": func(rt *rapid.T) {
				got, err := os.ReadFile(target)
				if !exists {
					if !errors.Is(err, os.ErrNotExist) {
						rt.Fatalf("file exists (%v), want absent", err)
					}
					return
				}
				if err != nil {
					rt.Fatal(err)
				}
				if !bytes.Equal(got, model) {
					rt.Fatalf("file = %q, want model %q", got, model)
				}
				if left, err := stagingFiles(dir); err != nil || len(left) != 0 {
					rt.Fatalf("staging files = %v (%v), want none", left, err)
				}
			},
		})
	})
}
