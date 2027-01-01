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
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	ateenvv1alpha "github.com/gke-labs/env-rl/proto/ateenv/v1alpha"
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
	// An empty string or a path that cleans to "/" disables boundary checking.
	// Confined paths resolve through os.Root, which rejects absolute symlinks even
	// when they point inside the root and relative symlinks that leave and re-enter
	// it. Processes without CAP_DAC_OVERRIDE or CAP_DAC_READ_SEARCH, including root
	// in default Substrate actors, need read permission on traversed directories.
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
	if cfg.RootDirectory != "" {
		cleanedRoot = filepath.Clean(cfg.RootDirectory)
		if cleanedRoot == "/" {
			cleanedRoot = ""
		}
	}

	return &Service{
		rootDir:        cleanedRoot,
		readBufferSize: cfg.ReadBufferSize,
	}
}

// resolveAndValidatePath validates that the target path does not escape the sandbox root directory.
// When confinement is enabled, it returns the path relative to the root; callers open the root
// separately so they can create it when allowed and map open errors in the operation's format.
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

	if s.rootDir == "" {
		return targetPath, nil
	}

	// Target path must equal rootDir or start with rootDir + separator.
	prefix := s.rootDir + string(filepath.Separator)
	if targetPath != s.rootDir && !strings.HasPrefix(targetPath, prefix) {
		return "", s.deniedPath(reqPath)
	}

	rel, err := filepath.Rel(s.rootDir, targetPath)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", s.deniedPath(reqPath)
	}

	return rel, nil
}

// openRoot opens the configured root, creating it first when create is set and it is missing.
func (s *Service) openRoot(create bool) (*os.Root, error) {
	root, err := os.OpenRoot(s.rootDir)
	if err != nil && create && errors.Is(err, os.ErrNotExist) {
		if mkdirErr := os.MkdirAll(s.rootDir, 0755); mkdirErr != nil {
			return nil, mkdirErr
		}
		return os.OpenRoot(s.rootDir)
	}
	return root, err
}

func closeRoot(root *os.Root) {
	if root != nil {
		_ = root.Close()
	}
}

func (s *Service) deniedPath(reqPath string) error {
	return status.Errorf(codes.PermissionDenied,
		"access denied: path %q is outside sandbox root directory %q", reqPath, s.rootDir)
}

// errPathEscapesText is the error text os.Root returns when a path resolves outside the root.
// os.Root does not export a sentinel error for this case.
const errPathEscapesText = "path escapes from parent"

func isPathEscape(err error) bool {
	for err != nil {
		if err.Error() == errPathEscapesText {
			return true
		}
		err = errors.Unwrap(err)
	}
	return false
}

func openFileAt(root *os.Root, name string, flag int, perm os.FileMode) (*os.File, error) {
	if root != nil {
		return root.OpenFile(name, flag, perm)
	}
	return os.OpenFile(name, flag, perm)
}

func statAt(root *os.Root, name string) (os.FileInfo, error) {
	if root != nil {
		return root.Stat(name)
	}
	return os.Stat(name)
}

// errNotRegular is returned by openRegularAt for a target that is not a regular file or directory.
var errNotRegular = errors.New("not a regular file or directory")

// openRegularAt opens name like openFileAt and closes root before returning, failing with
// errNotRegular, without blocking and without keeping a descriptor, when name is a FIFO,
// socket, or device (GC-5). It stats name first so existing non-regular targets fail without an
// open (which would wake a FIFO peer or open a terminal device), then opens with O_NONBLOCK so a
// target swapped in before the open cannot block, checks the open file's type, and clears
// O_NONBLOCK before returning.
func openRegularAt(root *os.Root, name string, flag int, perm os.FileMode) (*os.File, error) {
	defer closeRoot(root)
	if info, err := statAt(root, name); err == nil {
		if !info.Mode().IsRegular() && !info.IsDir() {
			return nil, errNotRegular
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	f, err := openFileAt(root, name, flag|openSpecialFlags, perm)
	if errors.Is(err, syscall.ENXIO) {
		return nil, errNotRegular
	}
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err == nil && !info.Mode().IsRegular() && !info.IsDir() {
		err = errNotRegular
	}
	if err == nil {
		err = clearNonblock(f)
	}
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

func (s *Service) notRegular() error {
	return status.Error(codes.FailedPrecondition, "target path is not a regular file or directory")
}

func mkdirAllAt(root *os.Root, name string, perm os.FileMode) error {
	if root != nil {
		return root.MkdirAll(name, perm)
	}
	return os.MkdirAll(name, perm)
}

func lstatAt(root *os.Root, name string) (os.FileInfo, error) {
	if root != nil {
		return root.Lstat(name)
	}
	return os.Lstat(name)
}

func renameAt(root *os.Root, oldname, newname string) error {
	if root != nil {
		return root.Rename(oldname, newname)
	}
	return os.Rename(oldname, newname)
}

func removeAt(root *os.Root, name string) error {
	if root != nil {
		return root.Remove(name)
	}
	return os.Remove(name)
}

func createTempAt(root *os.Root, dir, prefix string) (*os.File, string, error) {
	var randBuf [8]byte
	for range 16 {
		if _, err := rand.Read(randBuf[:]); err != nil {
			return nil, "", fmt.Errorf("generate temporary file name: %w", err)
		}
		name := filepath.Join(dir, prefix+hex.EncodeToString(randBuf[:]))
		var (
			f   *os.File
			err error
		)
		if root != nil {
			f, err = root.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
		} else {
			f, err = os.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
		}
		if errors.Is(err, os.ErrExist) {
			continue
		}
		if err != nil {
			return nil, "", err
		}
		return f, name, nil
	}
	return nil, "", errors.New("exhausted retries creating temporary file")
}

// ReadFile streams the contents of a file in chunks to prevent memory bloat/OOM.
func (s *Service) ReadFile(req *ateenvv1alpha.ReadFileRequest, stream ateenvv1alpha.FileSystemService_ReadFileServer) error {
	reqPath := req.GetPath()
	filePath, err := s.resolveAndValidatePath(reqPath)
	if err != nil {
		return err
	}

	// Mask to permission bits before deciding whether to create: a nonzero
	// request mode with only type bits set still behaves as a read without mode.
	mode := os.FileMode(req.GetMode()).Perm()

	var root *os.Root
	if s.rootDir != "" {
		root, err = s.openRoot(mode != 0)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return status.Errorf(codes.NotFound, "file %q not found", reqPath)
			}
			if errors.Is(err, os.ErrPermission) {
				return status.Errorf(codes.PermissionDenied, "permission denied reading %q", reqPath)
			}
			return status.Errorf(codes.Internal, "failed to open file %q: %v", reqPath, err)
		}
	}

	// With a mode, a missing file is created empty instead of being an error.
	flags := os.O_RDONLY
	if mode != 0 {
		flags |= os.O_CREATE
		if dir := filepath.Dir(filePath); dir != "" && dir != "." {
			if err := mkdirAllAt(root, dir, 0755); err != nil {
				closeRoot(root)
				if isPathEscape(err) {
					return s.deniedPath(reqPath)
				}
				return status.Errorf(codes.Internal, "failed to create parent directories for %q: %v", reqPath, err)
			}
		}
	}

	f, err := openRegularAt(root, filePath, flags, mode)
	if err != nil {
		if isPathEscape(err) {
			return s.deniedPath(reqPath)
		}
		if errors.Is(err, errNotRegular) {
			return s.notRegular()
		}
		if errors.Is(err, os.ErrNotExist) {
			return status.Errorf(codes.NotFound, "file %q not found", reqPath)
		}
		if errors.Is(err, os.ErrPermission) {
			return status.Errorf(codes.PermissionDenied, "permission denied reading %q", reqPath)
		}
		return status.Errorf(codes.Internal, "failed to open file %q: %v", reqPath, err)
	}
	defer f.Close()

	h := sha256.New()
	buf := make([]byte, s.readBufferSize)
	for {
		// A canceled client ends the read even when Send would still succeed (GC-6).
		if err := stream.Context().Err(); err != nil {
			return status.FromContextError(err).Err()
		}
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
			return status.Errorf(codes.Internal, "failed to read file %q: %v", reqPath, readErr)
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
		stagedRoot             *os.Root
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
			_ = removeAt(stagedRoot, tempPath)
		}
		closeRoot(stagedRoot)
	}()

	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			// Client finished sending chunks
			if f == nil {
				return status.Error(codes.InvalidArgument, "no file data received")
			}

			gotSHA256 := hex.EncodeToString(h.Sum(nil))
			if staged {
				// Compare the digest while f is still open at 0600, then chmod
				// through the open file descriptor before closing to avoid a
				// path-based symlink swap race on os.Chmod.
				if gotSHA256 != expectedSHA256 {
					closeErr := f.Close()
					f = nil
					if closeErr != nil {
						return status.Errorf(codes.Internal, "failed to close file %q: %v", reqPath, closeErr)
					}
					return status.Errorf(codes.DataLoss, "sha256 mismatch for %q: expected %s, got %s", reqPath, expectedSHA256, gotSHA256)
				}

				finalMode := os.FileMode(0644)
				if hasExistingRegularMode {
					finalMode = existingRegularMode
				} else {
					if reqMode != 0 {
						finalMode = os.FileMode(reqMode).Perm()
					}
					var umaskErr error
					finalMode, umaskErr = applyProcessUmask(stagedRoot, filepath.Dir(tempPath), finalMode)
					if umaskErr != nil {
						if isPathEscape(umaskErr) {
							return s.deniedPath(reqPath)
						}
						return status.Errorf(codes.Internal, "failed to chmod file %q: %v", reqPath, umaskErr)
					}
				}
				if err := f.Chmod(finalMode); err != nil {
					return status.Errorf(codes.Internal, "failed to chmod file %q: %v", reqPath, err)
				}
				if err := f.Close(); err != nil {
					f = nil
					return status.Errorf(codes.Internal, "failed to close file %q: %v", reqPath, err)
				}
				f = nil

				if err := renameAt(stagedRoot, tempPath, filePath); err != nil {
					if isPathEscape(err) {
						return s.deniedPath(reqPath)
					}
					return status.Errorf(codes.Internal, "failed to rename file %q: %v", reqPath, err)
				}
				tempPath = ""
			} else {
				if err := f.Close(); err != nil {
					f = nil
					return status.Errorf(codes.Internal, "failed to close file %q: %v", reqPath, err)
				}
				f = nil
				if expectedSHA256 != "" && gotSHA256 != expectedSHA256 {
					return status.Errorf(codes.DataLoss, "sha256 mismatch for %q: expected %s, got %s", reqPath, expectedSHA256, gotSHA256)
				}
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
				if s.rootDir != "" && filePath == "." {
					return status.Error(codes.InvalidArgument, "cannot overwrite sandbox root directory")
				}

				if s.rootDir != "" {
					stagedRoot, err = s.openRoot(true)
					if err != nil {
						if errors.Is(err, os.ErrPermission) {
							return status.Errorf(codes.PermissionDenied, "permission denied opening %q: %v", reqPath, err)
						}
						return status.Errorf(codes.Internal, "failed to create file %q: %v", reqPath, err)
					}
				}

				if info, statErr := lstatAt(stagedRoot, filePath); statErr == nil {
					if info.IsDir() {
						return status.Error(codes.InvalidArgument, "target path is a directory")
					}
					if info.Mode().IsRegular() {
						existingRegularMode = info.Mode().Perm()
						hasExistingRegularMode = true
					}
				} else if !errors.Is(statErr, os.ErrNotExist) {
					if isPathEscape(statErr) {
						return s.deniedPath(reqPath)
					}
					if errors.Is(statErr, os.ErrPermission) {
						return status.Errorf(codes.PermissionDenied, "permission denied opening %q: %v", reqPath, statErr)
					}
					return status.Errorf(codes.Internal, "failed to stat file %q: %v", reqPath, statErr)
				}

				dir := filepath.Dir(filePath)
				if dir != "" && dir != "." {
					if err := mkdirAllAt(stagedRoot, dir, 0755); err != nil {
						if isPathEscape(err) {
							return s.deniedPath(reqPath)
						}
						return status.Errorf(codes.Internal, "failed to create parent directories for %q: %v", reqPath, err)
					}
				}

				f, tempPath, err = createTempAt(stagedRoot, dir, ".sha256-")
				if err != nil {
					if isPathEscape(err) {
						return s.deniedPath(reqPath)
					}
					if errors.Is(err, os.ErrPermission) {
						return status.Errorf(codes.PermissionDenied, "permission denied opening %q: %v", reqPath, err)
					}
					return status.Errorf(codes.Internal, "failed to create file %q: %v", reqPath, err)
				}
			} else {
				// Without a seek offset the file is replaced; with one, existing
				// content is preserved and writing starts at the offset.
				flags := os.O_CREATE | os.O_WRONLY | os.O_TRUNC
				if seekOffset > 0 {
					flags = os.O_CREATE | os.O_WRONLY
				}

				var root *os.Root
				if s.rootDir != "" {
					root, err = s.openRoot(true)
					if err != nil {
						if errors.Is(err, os.ErrPermission) {
							return status.Errorf(codes.PermissionDenied, "permission denied opening %q: %v", reqPath, err)
						}
						return status.Errorf(codes.Internal, "failed to create file %q: %v", reqPath, err)
					}
				}

				dir := filepath.Dir(filePath)
				if dir != "" && dir != "." {
					if err := mkdirAllAt(root, dir, 0755); err != nil {
						closeRoot(root)
						if isPathEscape(err) {
							return s.deniedPath(reqPath)
						}
						return status.Errorf(codes.Internal, "failed to create parent directories for %q: %v", reqPath, err)
					}
				}

				mode := os.FileMode(0644)
				if reqMode != 0 {
					mode = os.FileMode(reqMode).Perm()
				}

				f, err = openRegularAt(root, filePath, flags, mode)
				if err != nil {
					if isPathEscape(err) {
						return s.deniedPath(reqPath)
					}
					if errors.Is(err, errNotRegular) {
						return s.notRegular()
					}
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
