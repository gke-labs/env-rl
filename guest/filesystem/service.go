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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"

	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// DefaultReadBufferSize is the buffer size for streaming file reads (64 KB).
	DefaultReadBufferSize = 64 * 1024
	// DefaultWorkspace is the default confined root directory for filesystem operations.
	DefaultWorkspace = "/workspace"
)

// Config holds configuration options for the FileSystemService.
type Config struct {
	// RootDirectory confines all file operations to this directory.
	// If set to "/" or empty string with DisableSandbox, boundary checking is disabled.
	RootDirectory string
	// ReadBufferSize is the buffer size used for streaming file reads.
	ReadBufferSize int
}

// DefaultConfig returns the default configuration for FileSystemService.
func DefaultConfig() Config {
	rootDir := DefaultWorkspace
	if env := os.Getenv("WORKSPACE"); env != "" {
		rootDir = env
	}
	return Config{
		RootDirectory:  rootDir,
		ReadBufferSize: DefaultReadBufferSize,
	}
}

// Service implements ateenvv1alpha.FileSystemServiceServer.
// It provides in-actor chunked file transfer and manipulation for cmd/ate-env-guest.
type Service struct {
	ateenvv1alpha.UnimplementedFileSystemServiceServer
	rootDir        string
	readBufferSize int
}

// NewService creates a new FileSystemServiceServer instance.
// If configs are provided, the first config is used; otherwise DefaultConfig() is used.
func NewService(configs ...Config) *Service {
	cfg := DefaultConfig()
	if len(configs) > 0 {
		cfg = configs[0]
		if cfg.ReadBufferSize <= 0 {
			cfg.ReadBufferSize = DefaultReadBufferSize
		}
	}

	var cleanedRoot string
	if cfg.RootDirectory != "" && cfg.RootDirectory != "/" {
		cleanedRoot = filepath.Clean(cfg.RootDirectory)
	}

	return &Service{
		rootDir:        cleanedRoot,
		readBufferSize: cfg.ReadBufferSize,
	}
}

// resolveAndValidatePath validates that the target path does not escape the sandbox root directory.
func (s *Service) resolveAndValidatePath(reqPath string) (string, error) {
	if reqPath == "" {
		return "", status.Error(codes.InvalidArgument, "file path cannot be empty")
	}

	var targetPath string
	if filepath.IsAbs(reqPath) {
		targetPath = filepath.Clean(reqPath)
	} else if s.rootDir != "" {
		targetPath = filepath.Clean(filepath.Join(s.rootDir, reqPath))
	} else {
		targetPath = filepath.Clean(reqPath)
	}

	// Boundary check if rootDirectory confinement is enabled
	if s.rootDir != "" && s.rootDir != "/" {
		// Target path must equal rootDir or start with rootDir + separator
		prefix := s.rootDir + string(filepath.Separator)
		if targetPath != s.rootDir && !strings.HasPrefix(targetPath, prefix) {
			return "", status.Errorf(codes.PermissionDenied,
				"access denied: path %q is outside sandbox root directory %q", reqPath, s.rootDir)
		}
	}

	return targetPath, nil
}

// ReadFile streams the contents of a file in chunks to prevent memory bloat/OOM.
func (s *Service) ReadFile(req *ateenvv1alpha.ReadFileRequest, stream ateenvv1alpha.FileSystemService_ReadFileServer) error {
	filePath, err := s.resolveAndValidatePath(req.GetPath())
	if err != nil {
		return err
	}

	// With a mode, a missing file is created empty instead of being an error.
	flags := os.O_RDONLY
	if req.GetMode() != 0 {
		flags |= os.O_CREATE
		if dir := filepath.Dir(filePath); dir != "" && dir != "." {
			if err := os.MkdirAll(dir, 0755); err != nil {
				return status.Errorf(codes.Internal, "failed to create parent directories for %q: %v", req.GetPath(), err)
			}
		}
	}

	f, err := os.OpenFile(filePath, flags, os.FileMode(req.GetMode()))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return status.Errorf(codes.NotFound, "file %q not found", req.GetPath())
		}
		if errors.Is(err, os.ErrPermission) {
			return status.Errorf(codes.PermissionDenied, "permission denied reading %q", req.GetPath())
		}
		return status.Errorf(codes.Internal, "failed to open file %q: %v", req.GetPath(), err)
	}
	defer f.Close()

	h := sha256.New()
	buf := make([]byte, s.readBufferSize)
	for {
		n, readErr := f.Read(buf)
		if n > 0 {
			_, _ = h.Write(buf[:n])
			if err := stream.Send(&ateenvv1alpha.ReadFileResponse{
				Chunk: buf[:n],
			}); err != nil {
				return err
			}
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return status.Errorf(codes.Internal, "failed to read file %q: %v", req.GetPath(), readErr)
		}
	}

	return stream.Send(&ateenvv1alpha.ReadFileResponse{
		Sha256: hex.EncodeToString(h.Sum(nil)),
	})
}

// isValidSHA256Hex reports whether s is 64 ASCII lowercase hexadecimal
// characters ([0-9a-f]{64}).
func isValidSHA256Hex(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := range len(s) {
		b := s[i]
		if !((b >= '0' && b <= '9') || (b >= 'a' && b <= 'f')) {
			return false
		}
	}
	return true
}

// WriteFile streams file chunks directly to disk with constant O(1) memory.
func (s *Service) WriteFile(stream ateenvv1alpha.FileSystemService_WriteFileServer) error {
	var (
		f                      *os.File
		totalBytes             int64
		filePath               string
		reqPath                string
		expectedSHA256         string
		staged                 bool
		tempPath               string
		reqMode                uint32
		existingRegularMode    os.FileMode
		hasExistingRegularMode bool
	)
	h := sha256.New()

	defer func() {
		if f != nil {
			_ = f.Close()
		}
		if tempPath != "" {
			_ = os.Remove(tempPath)
		}
	}()

	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			// Client finished sending chunks
			if f == nil {
				return status.Error(codes.InvalidArgument, "no file data received")
			}
			if err := f.Close(); err != nil {
				f = nil
				return status.Errorf(codes.Internal, "failed to close file %q: %v", reqPath, err)
			}
			f = nil

			gotSHA256 := hex.EncodeToString(h.Sum(nil))
			if expectedSHA256 != "" && gotSHA256 != expectedSHA256 {
				return status.Errorf(codes.DataLoss, "sha256 mismatch for %q: expected %s, got %s", reqPath, expectedSHA256, gotSHA256)
			}
			if staged {
				finalMode := os.FileMode(0644)
				if hasExistingRegularMode {
					finalMode = existingRegularMode
				} else {
					if reqMode != 0 {
						finalMode = os.FileMode(reqMode) & 0o777
					}
					var umaskErr error
					finalMode, umaskErr = applyProcessUmask(filepath.Dir(tempPath), finalMode)
					if umaskErr != nil {
						return status.Errorf(codes.Internal, "failed to chmod file %q: %v", reqPath, umaskErr)
					}
				}
				if err := os.Chmod(tempPath, finalMode); err != nil {
					return status.Errorf(codes.Internal, "failed to chmod file %q: %v", reqPath, err)
				}
				if err := os.Rename(tempPath, filePath); err != nil {
					return status.Errorf(codes.Internal, "failed to rename file %q: %v", reqPath, err)
				}
				tempPath = ""
			}
			return stream.SendAndClose(&ateenvv1alpha.WriteFileResponse{
				BytesWritten: totalBytes,
				Sha256:       gotSHA256,
			})
		}
		if err != nil {
			return err
		}

		// Initialize file on the first message
		if f == nil {
			reqPath = req.GetPath()
			validatedPath, pathErr := s.resolveAndValidatePath(reqPath)
			if pathErr != nil {
				return pathErr
			}
			filePath = validatedPath

			seekOffset := req.GetSeekOffset()
			if seekOffset < 0 {
				return status.Error(codes.InvalidArgument, "seek_offset cannot be negative")
			}

			expectedSHA256 = req.GetExpectedSha256()
			if expectedSHA256 != "" && !isValidSHA256Hex(expectedSHA256) {
				return status.Error(codes.InvalidArgument, "expected_sha256 must be 64 lowercase hexadecimal characters")
			}

			reqMode = req.GetMode()
			staged = expectedSHA256 != "" && seekOffset == 0
			if staged {
				if s.rootDir != "" && filePath == s.rootDir {
					return status.Error(codes.InvalidArgument, "cannot overwrite sandbox root directory")
				}
				if info, statErr := os.Lstat(filePath); statErr == nil {
					if info.IsDir() {
						return status.Error(codes.InvalidArgument, "target path is a directory")
					}
					if info.Mode().IsRegular() {
						existingRegularMode = info.Mode().Perm()
						hasExistingRegularMode = true
					}
				} else if !errors.Is(statErr, os.ErrNotExist) {
					if errors.Is(statErr, os.ErrPermission) {
						return status.Errorf(codes.PermissionDenied, "permission denied opening %q: %v", reqPath, statErr)
					}
					return status.Errorf(codes.Internal, "failed to stat file %q: %v", reqPath, statErr)
				}
			}

			// Ensure parent directory exists
			dir := filepath.Dir(filePath)
			if dir != "" && dir != "." {
				if err := os.MkdirAll(dir, 0755); err != nil {
					return status.Errorf(codes.Internal, "failed to create parent directories for %q: %v", reqPath, err)
				}
			}

			if staged {
				f, err = os.CreateTemp(dir, ".sha256-*")
				if err != nil {
					if errors.Is(err, os.ErrPermission) {
						return status.Errorf(codes.PermissionDenied, "permission denied opening %q: %v", reqPath, err)
					}
					return status.Errorf(codes.Internal, "failed to create file %q: %v", reqPath, err)
				}
				tempPath = f.Name()
			} else {
				mode := os.FileMode(0644)
				if reqMode != 0 {
					mode = os.FileMode(reqMode)
				}

				// Without a seek offset the file is replaced; with one, existing
				// content is preserved and writing starts at the offset.
				flags := os.O_CREATE | os.O_WRONLY | os.O_TRUNC
				if seekOffset > 0 {
					flags = os.O_CREATE | os.O_WRONLY
				}

				f, err = os.OpenFile(filePath, flags, mode)
				if err != nil {
					if errors.Is(err, os.ErrPermission) {
						return status.Errorf(codes.PermissionDenied, "permission denied opening %q: %v", reqPath, err)
					}
					return status.Errorf(codes.Internal, "failed to create file %q: %v", reqPath, err)
				}
				if seekOffset > 0 {
					if _, err := f.Seek(seekOffset, io.SeekStart); err != nil {
						return status.Errorf(codes.Internal, "failed to seek in file %q: %v", reqPath, err)
					}
				}
			}
		}

		// Write chunk data
		chunk := req.GetChunk()
		if len(chunk) > 0 {
			n, writeErr := f.Write(chunk)
			if writeErr != nil {
				return status.Errorf(codes.Internal, "failed to write to file %q: %v", reqPath, writeErr)
			}
			_, _ = h.Write(chunk[:n])
			totalBytes += int64(n)
		}
	}
}
