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

package job

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/benchmarking/schema"
)

// streamFakeExecutor serves each pod's tar archive through Stream, written
// lazily by archive. Output builds the same archive in memory, so a harvest
// that ignores Stream still succeeds and only the allocation check fails.
type streamFakeExecutor struct {
	*clusterFakeExecutor
	archive func(io.Writer) error
	// waitErr is what wait (or Output) returns once the archive is read.
	waitErr error
	// blockWait makes wait return only after ctx is cancelled, like a
	// kubectl stuck writing into a pipe nobody reads.
	blockWait bool
	streams   int
}

func (f *streamFakeExecutor) Output(ctx context.Context, name string, env map[string]string, args ...string) ([]byte, error) {
	if !strings.Contains(strings.Join(args, " "), " exec ") {
		return f.clusterFakeExecutor.Output(ctx, name, env, args...)
	}
	if f.waitErr != nil {
		return nil, f.waitErr
	}
	var buf bytes.Buffer
	if err := f.archive(&buf); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (f *streamFakeExecutor) Stream(ctx context.Context, _ string, _ map[string]string, _ ...string) (io.ReadCloser, func() error, error) {
	f.streams++
	pr, pw := io.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		pw.CloseWithError(f.archive(pw))
	}()
	wait := func() error {
		if f.blockWait {
			<-ctx.Done()
			return errors.New("signal: killed")
		}
		<-done
		return f.waitErr
	}
	return pr, wait, nil
}

// lazyTar writes files `trace-<i>.jsonl` of size bytes each from one reused
// chunk, so the generator itself allocates almost nothing.
func lazyTar(files int, size int64) func(io.Writer) error {
	return func(w io.Writer) error {
		chunk := bytes.Repeat([]byte("x"), 64<<10)
		tw := tar.NewWriter(w)
		for i := 0; i < files; i++ {
			if err := tw.WriteHeader(&tar.Header{Name: fmt.Sprintf("./trace-%d.jsonl", i), Typeflag: tar.TypeReg, Mode: 0o644, Size: size}); err != nil {
				return err
			}
			for left := size; left > 0; {
				n := min(left, int64(len(chunk)))
				if _, err := tw.Write(chunk[:n]); err != nil {
					return err
				}
				left -= n
			}
		}
		return tw.Close()
	}
}

func streamDriver(dir string) *RealJobDriver {
	return &RealJobDriver{
		RunID: "run-stream", Namespace: "ns", OutDir: dir,
		Spec: schema.JobSpec{
			Name: "j", Mode: schema.JobModeReal, TrainerManifest: "m.yaml", TraceMode: "trace",
			TraceCollection: &schema.TraceCollection{PodSelector: "app=j", RemoteDir: "/tmp/ate-traces"},
		},
	}
}

func TestCollectPodTracesStreamsArchiveWithBoundedMemory(t *testing.T) {
	const files, size = 4, int64(16 << 20)
	const archiveBytes = files * size
	fake := &streamFakeExecutor{
		clusterFakeExecutor: &clusterFakeExecutor{pods: []string{"worker-a"}},
		archive:             lazyTar(files, size),
	}
	traceDir := t.TempDir()

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	n, err := streamDriver(traceDir).collectPodTraces(context.Background(), fake, nil, traceDir)
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatalf("collectPodTraces: %v", err)
	}
	if n != files {
		t.Fatalf("wrote %d files, want %d", n, files)
	}
	for i := 0; i < files; i++ {
		st, err := os.Stat(filepath.Join(traceDir, "worker-a", fmt.Sprintf("trace-%d.jsonl", i)))
		if err != nil || st.Size() != size {
			t.Fatalf("trace-%d.jsonl: stat %v, err %v, want %d bytes", i, st, err, size)
		}
	}
	if fake.streams != 1 {
		t.Fatalf("Stream calls = %d, want 1", fake.streams)
	}
	// Buffering the archive allocates at least archiveBytes; streaming
	// allocates a few copy buffers.
	alloc := after.TotalAlloc - before.TotalAlloc
	t.Logf("harvest of a %d-byte archive allocated %d bytes", archiveBytes, alloc)
	if alloc > uint64(archiveBytes/8) {
		t.Fatalf("harvest allocated %d bytes for a %d-byte archive, want under %d", alloc, archiveBytes, archiveBytes/8)
	}
}

func TestCollectPodTracesStreamReportsExitErrorWithStderr(t *testing.T) {
	fake := &streamFakeExecutor{
		clusterFakeExecutor: &clusterFakeExecutor{pods: []string{"worker-a"}},
		archive:             lazyTar(1, 10),
		waitErr:             errors.New("exit status 1: tar: ./trace-0.jsonl: file changed as we read it"),
	}
	traceDir := t.TempDir()
	_, err := streamDriver(traceDir).collectPodTraces(context.Background(), fake, nil, traceDir)
	if err == nil || !strings.Contains(err.Error(), "kubectl exec worker-a tar") || !strings.Contains(err.Error(), "file changed") {
		t.Fatalf("err = %v, want the exit error with stderr naming the pod", err)
	}
}

func TestCollectPodTracesStreamSkipsPodWithoutTraceDir(t *testing.T) {
	fake := &streamFakeExecutor{
		clusterFakeExecutor: &clusterFakeExecutor{pods: []string{"head"}},
		archive:             func(io.Writer) error { return nil },
		waitErr:             errors.New("exit status 42: command terminated with exit code 42"),
	}
	traceDir := t.TempDir()
	n, err := streamDriver(traceDir).collectPodTraces(context.Background(), fake, nil, traceDir)
	if err != nil || n != 0 {
		t.Fatalf("n=%d err=%v, want the pod skipped", n, err)
	}
}

func TestCollectPodTracesStreamKillsCommandOnExtractError(t *testing.T) {
	fake := &streamFakeExecutor{
		clusterFakeExecutor: &clusterFakeExecutor{pods: []string{"worker-a"}},
		archive: func(w io.Writer) error {
			// Not a tar header, then more output nobody reads.
			_, err := w.Write(bytes.Repeat([]byte("junk"), 256<<10))
			return err
		},
		blockWait: true,
	}
	traceDir := t.TempDir()
	errc := make(chan error, 1)
	go func() {
		_, err := streamDriver(traceDir).collectPodTraces(context.Background(), fake, nil, traceDir)
		errc <- err
	}()
	select {
	case err := <-errc:
		if err == nil || !strings.Contains(err.Error(), "extract traces from worker-a") || !strings.Contains(err.Error(), "signal: killed") {
			t.Fatalf("err = %v, want the extract error and the killed command", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("harvest hung: the command was not killed after the extract error")
	}
}

func TestOSCommandExecutorStreamFoldsStderrIntoWaitError(t *testing.T) {
	rc, wait, err := OSCommandExecutor{}.Stream(context.Background(), "sh", nil, "-c", "echo out; echo boom >&2; exit 3")
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	out, err := io.ReadAll(rc)
	if err != nil || string(out) != "out\n" {
		t.Fatalf("stdout = %q, err %v, want %q", out, err, "out\n")
	}
	if err := wait(); err == nil || !strings.Contains(err.Error(), "exit status 3") || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("wait = %v, want exit status 3 with stderr", err)
	}
}
