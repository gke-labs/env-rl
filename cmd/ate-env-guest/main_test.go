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
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/agent-substrate/env/guest"
	"github.com/agent-substrate/env/guest/process"
	"github.com/agent-substrate/env/internal/telemetry"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestServerHealthzAndGRPC(t *testing.T) {
	tempDir := t.TempDir()
	cfg := guest.Config{
		Workspace:        tempDir,
		LogDir:           tempDir,
		EnableProcess:    true,
		EnableFileSystem: true,
	}

	grpcServer, cleanup, err := guest.NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to initialize guest server: %v", err)
	}
	defer cleanup()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "ok\n")
	})
	mux.Handle("/", grpcServer)

	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)

	srv := &http.Server{
		Handler:   mux,
		Protocols: &protocols,
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	defer lis.Close()

	go func() {
		_ = srv.Serve(lis)
	}()
	defer func() {
		grpcServer.GracefulStop()
		_ = srv.Shutdown(context.Background())
	}()

	// 1. Test HTTP GET /readyz over HTTP/1.1
	resp, err := http.Get("http://" + lis.Addr().String() + "/readyz")
	if err != nil {
		t.Fatalf("HTTP GET /readyz failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("status = %d, want 200", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("failed to read body: %v", err)
	}
	if string(body) != "ok\n" {
		t.Errorf("body = %q, want %q", string(body), "ok\n")
	}

	// 2. Test gRPC over HTTP/2 cleartext (h2c)
	ctx := context.Background()
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("failed to dial gRPC: %v", err)
	}
	defer conn.Close()

	fsClient := ateenvv1alpha.NewFileSystemServiceClient(conn)
	testFile := filepath.Join(tempDir, "hello.txt")
	writeStream, err := fsClient.WriteFile(ctx)
	if err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}
	if err := writeStream.Send(&ateenvv1alpha.WriteFileRequest{
		Path:  testFile,
		Chunk: []byte("hello world"),
	}); err != nil {
		t.Fatalf("failed to send chunk: %v", err)
	}
	writeRes, err := writeStream.CloseAndRecv()
	if err != nil {
		t.Fatalf("WriteFile CloseAndRecv failed: %v", err)
	}
	if writeRes.BytesWritten != int64(len("hello world")) {
		t.Fatalf("expected %d bytes, got %d", len("hello world"), writeRes.BytesWritten)
	}
}

// TestWF26GuestCountsOutputDetached checks WF-26 through the guest server
// with the metrics that --enable-metrics wires: a command that leaves a
// descendant with its stdout and stderr adds 2 to
// ate_env_guest_process_output_detached_total{reason="grace"}. The reasons
// of guest/process are the ones the family has from the start, so no reason
// makes a series that the documentation does not name.
func TestWF26GuestCountsOutputDetached(t *testing.T) {
	tempDir := t.TempDir()
	metrics := telemetry.NewGuestMetrics()
	grpcServer, cleanup, err := guest.NewServer(guest.Config{
		Workspace:               tempDir,
		LogDir:                  tempDir,
		EnableProcess:           true,
		OnProcessExit:           metrics.ObserveProcess,
		OnProcessOutputDetached: metrics.CountOutputDetached,
	})
	if err != nil {
		t.Fatalf("failed to initialize guest server: %v", err)
	}
	t.Cleanup(cleanup)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	go func() { _ = grpcServer.Serve(lis) }()
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("failed to dial gRPC: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client := ateenvv1alpha.NewProcessServiceClient(conn)

	ctx := context.Background()
	proc, err := client.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{Command: []string{"sh", "-c", `sleep 30 & echo $!`}})
	if err != nil {
		t.Fatal(err)
	}
	stream, err := client.StreamProcessOutput(ctx, &ateenvv1alpha.StreamProcessOutputRequest{ProcessId: proc.GetProcessId(), Follow: true})
	if err != nil {
		t.Fatal(err)
	}
	var stdout strings.Builder
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("stream recv: %v", err)
		}
		stdout.Write(msg.GetStdout())
	}
	pid, err := strconv.Atoi(strings.TrimSpace(stdout.String()))
	if err != nil {
		t.Fatalf("descendant pid from output %q: %v", stdout.String(), err)
	}
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })

	series := func() map[string]float64 {
		t.Helper()
		mfs, err := metrics.Registry().Gather()
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]float64{}
		for _, mf := range mfs {
			if mf.GetName() != telemetry.MetricGuestProcessOutputDetachedTotal {
				continue
			}
			for _, m := range mf.GetMetric() {
				got[m.GetLabel()[0].GetValue()] = m.GetCounter().GetValue()
			}
		}
		return got
	}
	if got := series(); len(got) != 3 || got[process.OutputDetachGrace] != 2 || got[process.OutputDetachTimeout] != 0 || got[process.OutputDetachDrainLimit] != 0 {
		t.Errorf("%s = %v after the exit, want %s 2, %s 0, and %s 0", telemetry.MetricGuestProcessOutputDetachedTotal, got, process.OutputDetachGrace, process.OutputDetachTimeout, process.OutputDetachDrainLimit)
	}
	// WF-28: wait_for_output_eof hitting command timeout increments reason="timeout".
	procTO, err := client.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
		Command:          []string{"sh", "-c", `sleep 30 & echo $!`},
		Timeout:          durationpb.New(400 * time.Millisecond),
		WaitForOutputEof: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	streamTO, err := client.StreamProcessOutput(ctx, &ateenvv1alpha.StreamProcessOutputRequest{ProcessId: procTO.GetProcessId(), Follow: true})
	if err != nil {
		t.Fatal(err)
	}
	var stdoutTO strings.Builder
	for {
		msg, err := streamTO.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("streamTO recv: %v", err)
		}
		stdoutTO.Write(msg.GetStdout())
	}
	pidTO, err := strconv.Atoi(strings.TrimSpace(stdoutTO.String()))
	if err != nil {
		t.Fatalf("descendant pid from timeout output %q: %v", stdoutTO.String(), err)
	}
	t.Cleanup(func() { _ = syscall.Kill(pidTO, syscall.SIGKILL) })
	if got := series(); len(got) != 3 || got[process.OutputDetachGrace] != 2 || got[process.OutputDetachTimeout] != 2 || got[process.OutputDetachDrainLimit] != 0 {
		t.Errorf("%s = %v after timeout detach, want %s 2, %s 2, and %s 0", telemetry.MetricGuestProcessOutputDetachedTotal, got, process.OutputDetachGrace, process.OutputDetachTimeout, process.OutputDetachDrainLimit)
	}
	metrics.CountOutputDetached(process.OutputDetachDrainLimit)
	if got := series(); len(got) != 3 || got[process.OutputDetachDrainLimit] != 1 {
		t.Errorf("%s = %v after one %s, want that reason at 1 and no fourth series", telemetry.MetricGuestProcessOutputDetachedTotal, got, process.OutputDetachDrainLimit)
	}
}

// TestWF27GuestOutputExitGrace checks WF-27 through the guest server:
// guest.Config.ProcessOutputExitGrace, which --output-exit-grace sets, is the
// output grace of the tracker. A child that holds the stdout of its command
// for 0.6 s loses its output with the default grace of 250 ms. With a grace
// of 30 s the output is in the stream, no stream is counted as left open, and
// the exit does not wait for the rest of the grace. NewServer refuses a
// negative grace.
func TestWF27GuestOutputExitGrace(t *testing.T) {
	tempDir := t.TempDir()
	metrics := telemetry.NewGuestMetrics()
	grpcServer, cleanup, err := guest.NewServer(guest.Config{
		Workspace:               tempDir,
		LogDir:                  tempDir,
		EnableProcess:           true,
		OnProcessOutputDetached: metrics.CountOutputDetached,
		ProcessOutputExitGrace:  30 * time.Second,
	})
	if err != nil {
		t.Fatalf("failed to initialize guest server: %v", err)
	}
	t.Cleanup(cleanup)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	go func() { _ = grpcServer.Serve(lis) }()
	t.Cleanup(grpcServer.Stop)
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("failed to dial gRPC: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client := ateenvv1alpha.NewProcessServiceClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	started := time.Now()
	proc, err := client.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{Command: []string{"sh", "-c", `(sleep 0.6; echo late) &`}})
	if err != nil {
		t.Fatal(err)
	}
	stream, err := client.StreamProcessOutput(ctx, &ateenvv1alpha.StreamProcessOutputRequest{ProcessId: proc.GetProcessId(), Follow: true})
	if err != nil {
		t.Fatal(err)
	}
	var stdout strings.Builder
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("stream recv after %v, so the exit waited for more than the child: %v", time.Since(started), err)
		}
		stdout.Write(msg.GetStdout())
	}
	if got := stdout.String(); got != "late\n" {
		t.Errorf("stdout = %q with a grace of 30 s, want %q", got, "late\n")
	}
	mfs, err := metrics.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() != telemetry.MetricGuestProcessOutputDetachedTotal {
			continue
		}
		for _, m := range mf.GetMetric() {
			if v := m.GetCounter().GetValue(); v != 0 {
				t.Errorf("%s{%s} = %v, want 0", mf.GetName(), m.GetLabel()[0].GetValue(), v)
			}
		}
	}

	_, refusedCleanup, err := guest.NewServer(guest.Config{LogDir: tempDir, EnableProcess: true, ProcessOutputExitGrace: -time.Millisecond})
	if err == nil {
		refusedCleanup()
		t.Error("NewServer took a negative ProcessOutputExitGrace")
	}
}
