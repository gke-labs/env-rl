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
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	"github.com/agent-substrate/env/internal/internaltest/testcerts"
	"github.com/agent-substrate/env/internal/routertls"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// shutdownTestWait bounds each wait of the shutdown tests for an event that
// the code under test must produce. A test that passes does not reach it.
const shutdownTestWait = 10 * time.Second

// receive returns the next value of ch, and fails the test when none comes.
func receive[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(shutdownTestWait):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

// awaitGoAway waits until conn leaves READY, which a gRPC client does when
// the server sends GOAWAY or closes the connection.
func awaitGoAway(t *testing.T, conn *grpc.ClientConn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTestWait)
	defer cancel()
	if !conn.WaitForStateChange(ctx, connectivity.Ready) {
		t.Fatal("the client connection stayed READY after the shutdown signal")
	}
}

// gatedEnvironments serves GetEnvironment. Each call reports on entered, and
// then returns when release is closed or fails when its context ends, which
// it reports by closing canceled. It serves one call per test.
type gatedEnvironments struct {
	ateenvv1alpha.UnimplementedEnvironmentServiceServer
	entered  chan struct{}
	release  chan struct{}
	canceled chan struct{}
}

func (g *gatedEnvironments) GetEnvironment(ctx context.Context, req *ateenvv1alpha.GetEnvironmentRequest) (*ateenvv1alpha.GetEnvironmentResponse, error) {
	g.entered <- struct{}{}
	select {
	case <-g.release:
		return &ateenvv1alpha.GetEnvironmentResponse{Environment: &ateenvv1alpha.Environment{Id: req.GetId()}}, nil
	case <-ctx.Done():
		close(g.canceled)
		return nil, status.FromContextError(ctx.Err()).Err()
	}
}

// drainServer is a gRPC server mounted on the server of newHTTPServer as in
// main, and served by serveAndDrain.
type drainServer struct {
	addr string
	envs *gatedEnvironments
	// signal ends the context of serveAndDrain, as SIGTERM does in main.
	signal context.CancelFunc
	// done gets what serveAndDrain returns.
	done chan error
}

// startDrainServer serves gatedEnvironments on / and routes on their paths
// with serveAndDrain, over TLS when serving is set and h2c otherwise.
func startDrainServer(t *testing.T, serving *tls.Config, drainTimeout time.Duration, routes map[string]http.Handler) *drainServer {
	t.Helper()
	envs := &gatedEnvironments{entered: make(chan struct{}, 1), release: make(chan struct{}), canceled: make(chan struct{})}
	grpcServer := grpc.NewServer()
	ateenvv1alpha.RegisterEnvironmentServiceServer(grpcServer, envs)
	mux := http.NewServeMux()
	for path, h := range routes {
		mux.Handle(path, h)
	}
	mux.Handle("/", grpcServer)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := newHTTPServer(ln.Addr().String(), mux, 0, serving)
	ctx, signal := context.WithCancel(context.Background())
	s := &drainServer{addr: ln.Addr().String(), envs: envs, signal: signal, done: make(chan error, 1)}
	go func() { s.done <- serveAndDrain(ctx, srv, ln, nil, drainTimeout) }()
	// For a test that fails before the shutdown ends.
	t.Cleanup(func() {
		signal()
		_ = srv.Close()
	})
	return s
}

// environmentCall is the result of one GetEnvironment call.
type environmentCall struct {
	resp *ateenvv1alpha.GetEnvironmentResponse
	err  error
}

// getEnvironment dials s with creds, starts GetEnvironment for "e1" and
// returns once the call is in its handler.
func (s *drainServer) getEnvironment(t *testing.T, creds credentials.TransportCredentials) (*grpc.ClientConn, <-chan environmentCall) {
	t.Helper()
	conn, err := grpc.NewClient(s.addr, grpc.WithTransportCredentials(creds))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	calls := make(chan environmentCall, 1)
	go func() {
		resp, err := ateenvv1alpha.NewEnvironmentServiceClient(conn).GetEnvironment(context.Background(), &ateenvv1alpha.GetEnvironmentRequest{Id: "e1"})
		calls <- environmentCall{resp, err}
	}()
	receive(t, s.envs.entered, "the call to reach its handler")
	return conn, calls
}

// TestAE40ShutdownLetsACallInFlightFinish checks AE-40 on serveAndDrain, the
// serve and shutdown path of main, over h2c and over TLS: a gRPC call that is
// in its handler when the shutdown starts gets its own response, and
// serveAndDrain returns after it.
func TestAE40ShutdownLetsACallInFlightFinish(t *testing.T) {
	ca := testcerts.NewAuthority(t, "test CA")
	certFile, keyFile := writePair(t, t.TempDir(), "serving", ca.Server(t, apiServerName))
	serving, err := routertls.ServingConfig(certFile, keyFile, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		serving *tls.Config
		creds   credentials.TransportCredentials
	}{
		{"h2c", nil, insecure.NewCredentials()},
		{"TLS", serving, credentials.NewTLS(clientTLS(ca))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := startDrainServer(t, tc.serving, shutdownDrainTimeout, nil)
			conn, calls := s.getEnvironment(t, tc.creds)

			s.signal()
			awaitGoAway(t, conn)
			select {
			case r := <-calls:
				t.Fatalf("the call ended before its handler returned: %v", r.err)
			case err := <-s.done:
				t.Fatalf("serveAndDrain returned with a call in flight: %v", err)
			default:
			}

			close(s.envs.release)
			if r := receive(t, calls, "the call to end"); r.err != nil || r.resp.GetEnvironment().GetId() != "e1" {
				t.Fatalf("the call in flight at shutdown = %v, %v, want environment e1", r.resp, r.err)
			}
			if err := receive(t, s.done, "serveAndDrain to return"); err != nil {
				t.Fatalf("serveAndDrain = %v, want nil after a shutdown", err)
			}
		})
	}
}

// heldCall is main in a child process with one ListPlacementDomains call in
// flight: the fake control plane holds the worker listing of that call until
// release is called.
type heldCall struct {
	main    *mainProcess
	conn    *grpc.ClientConn
	calls   <-chan error
	release func()
}

// startMainWithHeldCall starts main in a child process and returns once the
// call waits for the control plane. The test ends the call's hold in any case.
func startMainWithHeldCall(t *testing.T) *heldCall {
	t.Helper()
	control := fakecontrol.New()
	entered := make(chan struct{}, 1)
	held := make(chan struct{})
	release := sync.OnceFunc(func() { close(held) })
	control.OnListWorkers = func() {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-held
	}
	controlAddr, stopControl, err := control.Serve()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stopControl)
	t.Cleanup(release)
	p := startMain(t, "-listen=127.0.0.1:0", "-ateapi="+controlAddr)

	conn, err := grpc.NewClient(p.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	calls := make(chan error, 1)
	go func() {
		_, err := ateenvv1alpha.NewEnvironmentServiceClient(conn).ListPlacementDomains(context.Background(), &ateenvv1alpha.ListPlacementDomainsRequest{})
		calls <- err
	}()
	receive(t, entered, "the call to reach the control plane")
	return &heldCall{main: p, conn: conn, calls: calls, release: release}
}

// TestAE40MainDrainsOnSIGTERM checks AE-40 and the exit status of AE-42
// through main in a child process: a call that waits for the control plane
// when main gets SIGTERM gets its own response, and main then exits with
// status 0.
func TestAE40MainDrainsOnSIGTERM(t *testing.T) {
	if runAsMain() {
		return
	}
	h := startMainWithHeldCall(t)
	p := h.main

	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	awaitGoAway(t, h.conn)
	select {
	case err := <-h.calls:
		t.Fatalf("the call ended before the control plane answered: %v; output:\n%s", err, p.logs())
	default:
	}

	h.release()
	if err := receive(t, h.calls, "the call to end"); err != nil {
		t.Fatalf("the call in flight at SIGTERM = %v, want OK; output:\n%s", err, p.logs())
	}
	receive(t, p.exited, "main to exit")
	if err := p.cmd.Wait(); err != nil {
		t.Fatalf("main exited with %v, want status 0; output:\n%s", err, p.logs())
	}
}

// TestAE41ShutdownClosesCallsThatOutliveTheDrain checks AE-41 on
// serveAndDrain, over h2c and over TLS: with a gRPC call and an HTTP/1.1
// response stream that do not end, the shutdown waits for the drain timeout
// and then returns. The gRPC client gets Unavailable, the HTTP stream breaks,
// and both handlers see their context end.
func TestAE41ShutdownClosesCallsThatOutliveTheDrain(t *testing.T) {
	const drainTimeout = 100 * time.Millisecond
	ca := testcerts.NewAuthority(t, "test CA")
	certFile, keyFile := writePair(t, t.TempDir(), "serving", ca.Server(t, apiServerName))
	serving, err := routertls.ServingConfig(certFile, keyFile, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		serving *tls.Config
		creds   credentials.TransportCredentials
		scheme  string
		client  *tls.Config
	}{
		{"h2c", nil, insecure.NewCredentials(), "http", nil},
		{"TLS", serving, credentials.NewTLS(clientTLS(ca)), "https", clientTLS(ca)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			streamCanceled := make(chan struct{})
			stream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusOK)
				if err := http.NewResponseController(w).Flush(); err != nil {
					t.Errorf("flushing the stream's headers: %v", err)
				}
				<-r.Context().Done()
				close(streamCanceled)
			})
			s := startDrainServer(t, tc.serving, drainTimeout, map[string]http.Handler{"GET /stream": stream})
			_, calls := s.getEnvironment(t, tc.creds)
			transport := &http.Transport{TLSClientConfig: tc.client}
			defer transport.CloseIdleConnections()
			resp, err := (&http.Client{Transport: transport}).Get(tc.scheme + "://" + s.addr + "/stream")
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.ProtoMajor != 1 {
				t.Fatalf("the HTTP stream uses %s, want HTTP/1.1", resp.Proto)
			}

			start := time.Now()
			s.signal()
			if err := receive(t, s.done, "serveAndDrain to return"); err != nil {
				t.Fatalf("serveAndDrain = %v, want nil after a shutdown", err)
			}
			if elapsed := time.Since(start); elapsed < drainTimeout {
				t.Errorf("serveAndDrain returned after %s, want the %s drain first", elapsed, drainTimeout)
			}

			if r := receive(t, calls, "the gRPC call to end"); status.Code(r.err) != codes.Unavailable {
				t.Errorf("the gRPC call open after the drain = %v, want Unavailable", r.err)
			}
			receive(t, s.envs.canceled, "the gRPC handler's context to end")
			read := make(chan error, 1)
			go func() {
				_, err := io.ReadAll(resp.Body)
				read <- err
			}()
			if err := receive(t, read, "the HTTP stream to end"); err == nil {
				t.Error("the HTTP stream open after the drain ended cleanly, want a closed connection")
			}
			receive(t, streamCanceled, "the HTTP handler's context to end")
		})
	}
}

// TestAE41MetricsServerStopsWithinTheDrain checks the metrics clause of
// AE-41 on serveAndDrain with the server of serveMetrics: a scrape that does
// not end gets the drain timeout and no more. When serveAndDrain returns, the
// metrics server has stopped and the connection of the scrape is closed, so
// the context of its handler has ended.
func TestAE41MetricsServerStopsWithinTheDrain(t *testing.T) {
	const drainTimeout = 100 * time.Millisecond
	scraping := make(chan struct{})
	scrapeCanceled := make(chan struct{})
	metricsSrv, metricsErr, err := serveMetrics("127.0.0.1:0", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(scraping)
		<-r.Context().Done()
		close(scrapeCanceled)
	}))
	if err != nil {
		t.Fatal(err)
	}
	// For a test that fails before the shutdown ends.
	t.Cleanup(func() { _ = metricsSrv.Close() })
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := newHTTPServer(ln.Addr().String(), http.NotFoundHandler(), 0, nil)
	t.Cleanup(func() { _ = srv.Close() })
	ctx, signal := context.WithCancel(context.Background())
	defer signal()
	done := make(chan error, 1)
	go func() { done <- serveAndDrain(ctx, srv, ln, metricsSrv, drainTimeout) }()
	go func() {
		if resp, err := http.Get("http://" + metricsSrv.Addr + "/metrics"); err == nil {
			resp.Body.Close()
		}
	}()
	receive(t, scraping, "the scrape to reach its handler")

	start := time.Now()
	signal()
	if err := receive(t, done, "serveAndDrain to return"); err != nil {
		t.Fatalf("serveAndDrain = %v, want nil after a shutdown", err)
	}
	if elapsed := time.Since(start); elapsed < drainTimeout {
		t.Errorf("serveAndDrain returned after %s, want the %s drain for the open scrape first", elapsed, drainTimeout)
	}
	// serveMetrics closes the channel when the metrics server stops.
	select {
	case err, ok := <-metricsErr:
		if ok {
			t.Errorf("the metrics server stopped with %v, want a shutdown", err)
		}
	case <-time.After(shutdownTestWait):
		t.Error("the metrics server still serves after serveAndDrain returned")
	}
	// The client of the scrape still waits for the response, so only a
	// closed connection ends the context of the handler.
	receive(t, scrapeCanceled, "the context of the scrape's handler to end")
}

// TestAE42ServeFailureIsReturned checks AE-42 on serveAndDrain: when the
// server fails and no signal came, serveAndDrain returns the failure at
// once, with no drain.
func TestAE42ServeFailureIsReturned(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	// Serve on a closed listener fails at once.
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	srv := newHTTPServer(ln.Addr().String(), http.NotFoundHandler(), 0, nil)
	done := make(chan error, 1)
	go func() { done <- serveAndDrain(context.Background(), srv, ln, nil, shutdownDrainTimeout) }()
	if err := receive(t, done, "serveAndDrain to return"); err == nil || errors.Is(err, http.ErrServerClosed) {
		t.Fatalf("serveAndDrain on a closed listener = %v, want the listener's error", err)
	}
}

// TestAE43ASignalDuringTheShutdownIsNotLost checks AE-43 on shutdownContext:
// the first signal ends the context, and the next signal reaches the function
// that ends the process in main, also when it comes before the first signal
// is handled, and when the shutdown started with no signal.
func TestAE43ASignalDuringTheShutdownIsNotLost(t *testing.T) {
	t.Run("two signals at once", func(t *testing.T) {
		// Both signals are in the channel before shutdownContext reads it.
		sigs := make(chan os.Signal, 2)
		sigs <- syscall.SIGTERM
		sigs <- os.Interrupt
		again := make(chan os.Signal, 1)
		ctx, stop := shutdownContext(sigs, func(sig os.Signal) { again <- sig })
		defer stop()
		receive(t, ctx.Done(), "the first signal to end the context")
		if sig := receive(t, again, "the second signal"); sig != os.Interrupt {
			t.Errorf("the signal during the shutdown = %v, want the interrupt", sig)
		}
	})
	t.Run("a signal after stop", func(t *testing.T) {
		// main calls stop when the metrics server fails.
		sigs := make(chan os.Signal, 2)
		again := make(chan os.Signal, 1)
		ctx, stop := shutdownContext(sigs, func(sig os.Signal) { again <- sig })
		select {
		case <-ctx.Done():
			t.Fatal("the context ended with no signal and no stop")
		default:
		}
		stop()
		receive(t, ctx.Done(), "stop to end the context")
		sigs <- syscall.SIGTERM
		if sig := receive(t, again, "the signal after stop"); sig != syscall.SIGTERM {
			t.Errorf("the signal during the shutdown = %v, want SIGTERM", sig)
		}
	})
}

// TestAE43SecondSignalEndsTheDrain checks AE-43 through main in a child
// process: while main drains a call that does not end, one more SIGTERM ends
// the process at once, with exit status 143.
func TestAE43SecondSignalEndsTheDrain(t *testing.T) {
	if runAsMain() {
		return
	}
	h := startMainWithHeldCall(t)
	p := h.main

	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	awaitGoAway(t, h.conn)
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case <-p.exited:
	case <-time.After(shutdownTestWait):
		t.Fatalf("main still runs %s after a second SIGTERM during the drain; output:\n%s", shutdownTestWait, p.logs())
	}
	var exit *exec.ExitError
	if err := p.cmd.Wait(); !errors.As(err, &exit) || exit.ExitCode() != 128+int(syscall.SIGTERM) {
		t.Fatalf("main exited with %v, want exit status 143; output:\n%s", err, p.logs())
	}
	if err := receive(t, h.calls, "the call to end"); status.Code(err) != codes.Unavailable {
		t.Errorf("the call that the second signal cut = %v, want Unavailable", err)
	}
}
