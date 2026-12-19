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

// Command ate-env-guest is the daemon that runs inside a Substrate actor
// and exposes command execution and filesystem access over gRPC
// (ProcessService and FileSystemService) with HTTP readiness probe support.
// It can also start and supervise extra runtimes next to itself (-sidecar),
// folding their readiness into /readyz (-sidecar-readyz). Container variables
// named with the sidecarenv.Prefix go only to those runtimes.
package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/agent-substrate/env/guest"
	"github.com/agent-substrate/env/internal/sidecarenv"
	"github.com/agent-substrate/env/internal/telemetry"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
)

func main() {
	runIfPID1()
	// Take the sidecar-only variables out of this process's environment
	// before anything is started, thus the commands of the process service
	// and their children never inherit them. Only the sidecars get them.
	sidecarEnv := sidecarenv.Take()

	listen := flag.String("listen", ":80", "address to serve the guest API on")
	logDir := flag.String("log-dir", "", "directory for process logs (defaults to /var/log/ate-jobs or temporary dir)")
	workspace := flag.String("workspace", "/", "workspace root directory")
	var sidecars, sidecarReadyz multiFlag
	flag.Var(&sidecars, "sidecar", "extra runtime to start next to the guest and keep running: an absolute binary path followed by its arguments, whitespace-separated (repeatable)")
	flag.Var(&sidecarReadyz, "sidecar-readyz", "URL that must answer 2xx before /readyz reports ready, e.g. http://127.0.0.1:44772/ready (repeatable)")
	sidecarEnvRequired := flag.Bool(sidecarenv.RequiredFlag, false, "exit unless the container has at least one "+sidecarenv.Prefix+"NAME variable for the sidecars; ate-env manifest template --sidecar-env sets it, thus a guest without sidecar-only variable support fails at flag parse instead of starting sidecars without them")
	enableTracing := flag.Bool("enable-tracing", false, "export OpenTelemetry traces over OTLP/gRPC, configured by OTEL_EXPORTER_OTLP_ENDPOINT and OTEL_EXPORTER_OTLP_INSECURE; continues the trace context ate-env-api sends")
	enableMetrics := flag.Bool("enable-metrics", false, "serve Prometheus metrics (ate_env_guest_process_duration_seconds, ate_env_guest_process_output_detached_total) at /metrics on the guest listener, without authentication, like the guest API on the same listener. The listener is reachable only inside the environment and through the atenet router (a request that names the environment in the ate-target-actor header); ate-env-api's port proxy refuses port 80 and ate-env manifest configures no scraper, so scrape it from inside the environment or from a client that can reach the router")
	outputExitGrace := flag.Duration("output-exit-grace", 0, "how long the guest waits, after a process started without a PTY exited, for a child that still holds its stdout or stderr, before it reports the exit and drops what the child writes later; the process keeps its concurrency slot during the wait. 0 means 250ms. Raise it when the guest logs output streams left open with the reason grace")
	flag.Parse()
	if *outputExitGrace < 0 {
		log.Fatalf("-output-exit-grace is negative: %v", *outputExitGrace)
	}
	if *sidecarEnvRequired && len(sidecarEnv) == 0 {
		log.Fatalf("-%s is set, but the container has no %sNAME variable: the sidecars would start without their sidecar-only environment", sidecarenv.RequiredFlag, sidecarenv.Prefix)
	}

	// Reject bad sidecar values before listening, so a misconfigured template
	// fails at actor start instead of looping on a restarting sidecar.
	var sidecarArgv [][]string
	for _, s := range sidecars {
		argv, err := parseSidecar(s)
		if err != nil {
			log.Fatalf("invalid -sidecar: %v", err)
		}
		sidecarArgv = append(sidecarArgv, argv)
	}
	gate := newReadyGate(sidecarReadyz)

	addr := *listen
	if addr == "" {
		addr = ":80"
	}

	cfg := guest.Config{
		ListenAddr:       addr,
		LogDir:           *logDir,
		Workspace:        *workspace,
		EnableProcess:    true,
		EnableFileSystem: true,
		EnableNetwork:    true,

		ProcessOutputExitGrace: *outputExitGrace,
	}
	if *enableTracing {
		shutdown, err := telemetry.SetupOTel(context.Background(), "ate-env-guest")
		if err != nil {
			log.Fatalf("-enable-tracing: %v", err)
		}
		defer shutdown()
		cfg.ServerOptions = append(cfg.ServerOptions, grpc.StatsHandler(otelgrpc.NewServerHandler()))
	}
	var metrics *telemetry.GuestMetrics
	if *enableMetrics {
		metrics = telemetry.NewGuestMetrics()
		cfg.OnProcessExit = metrics.ObserveProcess
		cfg.OnProcessOutputDetached = metrics.CountOutputDetached
	}

	grpcServer, cleanup, err := guest.NewServer(cfg)
	if err != nil {
		log.Fatalf("failed to initialize guest server: %v", err)
	}
	defer cleanup()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /readyz", readyzHandler(gate))
	if metrics != nil {
		mux.Handle("GET /metrics", metrics.Handler())
	}
	mux.Handle("/", grpcServer)

	// Enable both HTTP/1.1 (for the /readyz probe) and unencrypted HTTP/2
	// (h2c, for gRPC services) on the same plaintext TCP listener.
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)

	srv := &http.Server{
		Handler:   mux,
		Protocols: &protocols,
	}

	lis, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("failed to listen on %s: %v", addr, err)
	}
	defer lis.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		log.Printf("\nShutting down ate-env-guest...")
		grpcServer.GracefulStop()
		_ = srv.Shutdown(context.Background())
	}()

	var supervisors sync.WaitGroup
	for _, argv := range sidecarArgv {
		log.Printf("starting sidecar %s", strings.Join(argv, " "))
		supervisors.Add(1)
		go func() {
			defer supervisors.Done()
			runSidecar(ctx, argv, sidecarEnv, log.Printf)
		}()
	}

	// Names only, never values: this line shows that the guest has
	// --sidecar-env support and which variables it took.
	log.Printf("sidecar-only variables taken from the environment, for the sidecars only: %v", sidecarenv.Names(sidecarEnv))
	log.Printf("ate-env-guest listening on %s (gRPC services=%s, workspace=%s, logdir=%s)",
		lis.Addr(), guest.FormatEnabledServices(cfg), cfg.Workspace, cfg.LogDir)
	if err := srv.Serve(lis); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("ate-env-guest server error: %v", err)
	}
	// The supervisors stop their process groups with SIGTERM, a grace period
	// and SIGKILL; that sequence needs this process to stay alive until it
	// has run. Inside an actor, PID 1 is the minimal init in runIfPID1, which
	// waits for this child process to exit before terminating the container.
	waitBounded(&supervisors, 2*sidecarStopGrace+time.Second)
}

// waitBounded waits for wg, but at most d.
func waitBounded(wg *sync.WaitGroup, d time.Duration) {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(d):
	}
}

// readyzHandler answers the wakeup probe: 200 once every sidecar readiness
// URL has answered 2xx, else 503 with the reason.
func readyzHandler(gate *readyGate) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if ok, why := gate.Ready(r.Context()); !ok {
			http.Error(w, why, http.StatusServiceUnavailable)
			return
		}
		io.WriteString(w, "ok\n")
	}
}
