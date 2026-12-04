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
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/compute/metadata"
	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	"github.com/agent-substrate/env/internal/internaltest/testcerts"
	"github.com/agent-substrate/env/internal/inventory"
	"github.com/agent-substrate/env/internal/reporter"
	"github.com/agent-substrate/env/internal/telemetry"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	atev1 "go.ate.dev/substrate/api/infra/k8s/ate/v1"
	atefake "go.ate.dev/substrate/pkg/client/clientset/versioned/fake"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubefake "k8s.io/client-go/kubernetes/fake"
)

// TestRunWritesSnapshotsOverGRPC (FS-15) runs the command's wiring: the control plane
// over gRPC and TLS, the Kubernetes lists, the directory store, the identity
// from the flags and the metrics listener, which counts the tick that wrote
// the snapshot. It stops when the context is done.
func TestRunWritesSnapshotsOverGRPC(t *testing.T) {
	ctrl := fakecontrol.New()
	if _, err := ctrl.CreateAtespace(context.Background(), &ateapipb.CreateAtespaceRequest{
		Atespace: &ateapipb.Atespace{Metadata: &ateapipb.ResourceMetadata{Name: "ate-env"}},
	}); err != nil {
		t.Fatal(err)
	}
	ctrl.AddWorker(fakecontrol.Worker("ate-env", "pool", "node-1", map[string]string{"ate-env/workerpool": "pool"}, 8))
	ctrl.AddTemplate(&ateapipb.ActorTemplate{Metadata: &ateapipb.ResourceMetadata{Atespace: "ate-env", Name: "default-template"}})
	if _, err := ctrl.CreateActor(context.Background(), &ateapipb.CreateActorRequest{Actor: &ateapipb.Actor{
		Metadata:      &ateapipb.ResourceMetadata{Atespace: "ate-env", Name: "env-1"},
		ActorTemplate: &ateapipb.ObjectRef{Atespace: "ate-env", Name: "default-template"},
	}}); err != nil {
		t.Fatal(err)
	}
	addr, stopControl, err := ctrl.Serve()
	if err != nil {
		t.Fatal(err)
	}
	defer stopControl()

	kube := kubefake.NewClientset(&appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ate-env", Name: "ate-env-api"},
		Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "ate-env-api", Image: "example.com/ate-env-api:v1"}},
		}}},
	})
	substrate := atefake.NewSimpleClientset(&atev1.WorkerPool{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ate-env", Name: "pool"},
		Spec:       atev1.WorkerPoolSpec{Replicas: 1},
	})

	dir := t.TempDir()
	healthLn, metricsLn := listen(t), listen(t)
	metricsAddr := metricsLn.Addr().String()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, kube, substrate, config{
			outDir: dir, project: "kind", cluster: "kind", location: "local",
			interval: time.Second, snapshotInterval: time.Second,
			ateapi: addr, skipVerify: true, healthLn: healthLn, metricsLn: metricsLn,
		})
	}()

	latest := filepath.Join(dir, filepath.FromSlash(reporter.LatestName("kind", "kind")))
	var data []byte
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		if data, err = os.ReadFile(latest); err == nil {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("run returned before a snapshot: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("no %s after 30 s", latest)
		}
	}
	// The tick observes its duration after its write.
	okCount := `ate_env_reporter_poll_duration_seconds_count{status="ok"} `
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		body := get(t, "http://"+metricsAddr+"/metrics")
		if strings.Contains(body, okCount) && !strings.Contains(body, okCount+"0\n") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("/metrics has no ok tick after 10 s:\n%s", body)
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("run = %v, want nil when the context is done", err)
	}

	snap, err := inventory.DecodeSnapshot(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if snap.Project != "kind" || snap.Cluster != "kind" || snap.Reporter.IntervalSeconds != 1 {
		t.Errorf("identity = %s/%s, interval %d s", snap.Project, snap.Cluster, snap.Reporter.IntervalSeconds)
	}
	if len(snap.Actors) != 1 || len(snap.Workers) != 1 || len(snap.WorkerPools) != 1 || len(snap.Deployments) != 1 {
		t.Errorf("snapshot holds %d actors, %d workers, %d pools, %d deployments; want one of each",
			len(snap.Actors), len(snap.Workers), len(snap.WorkerPools), len(snap.Deployments))
	}
}

// TestReportAndServeStopsTheReportWhenTheServerFails: when the health server
// fails, reportAndServe returns only after the report loop has returned, so
// the caller closes the clients with no tick in flight and nothing leaks
// while the caller's context stays open.
func TestReportAndServeStopsTheReportWhenTheServerFails(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	// Serve on a closed listener fails at once.
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	var returned atomic.Bool
	report := func(ctx context.Context) {
		<-ctx.Done()
		// A tick that is cut takes a moment to return.
		time.Sleep(50 * time.Millisecond)
		returned.Store(true)
	}

	// The caller's context stays open: only the server's failure ends it.
	err = reportAndServe(t.Context(), report, server{name: "health", srv: newHTTPServer(healthHandler(func() bool { return true })), ln: ln})
	if err == nil || !strings.Contains(err.Error(), "health server") {
		t.Fatalf("reportAndServe = %v, want the health server's error", err)
	}
	if !returned.Load() {
		t.Error("reportAndServe returned while the report loop still ran")
	}
}

// TestReportAndServeShutsDownTheOtherServer: when the metrics server fails,
// reportAndServe also shuts the health server down, so its listener does
// not outlive the call.
func TestReportAndServeShutsDownTheOtherServer(t *testing.T) {
	healthLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	metricsLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	metricsLn.Close()
	health := server{name: "health", srv: newHTTPServer(healthHandler(func() bool { return true })), ln: healthLn}
	metrics := server{name: "metrics", srv: newHTTPServer(http.NotFoundHandler()), ln: metricsLn}
	err = reportAndServe(t.Context(), func(ctx context.Context) { <-ctx.Done() }, health, metrics)
	if err == nil || !strings.Contains(err.Error(), "metrics server") {
		t.Fatalf("reportAndServe = %v, want the metrics server's error", err)
	}
	if resp, err := http.Get("http://" + healthLn.Addr().String() + "/healthz"); err == nil {
		resp.Body.Close()
		t.Error("the health server still answers after reportAndServe returned")
	}
}

// listen returns a loopback listener on a free port; run closes it.
func listen(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return ln
}

// FS-15 (docs/plans/sandbox-fleet-site/acceptance-criteria.md): with
// -enable-tracing the control-plane connection is traced and the reporter
// starts a span per tick; with a metrics listener each tick is observed.
// Without them, neither is set.
// run closes the listeners it is given when it fails before serving.
func TestRunClosesTheListenersOnError(t *testing.T) {
	health, metrics := listen(t), listen(t)
	err := run(t.Context(), nil, nil, config{
		outDir: t.TempDir(), project: "p", cluster: "a/b", location: "l",
		interval: time.Second, snapshotInterval: time.Hour, ateapi: "127.0.0.1:1",
		healthLn: health, metricsLn: metrics,
	})
	if err == nil {
		t.Fatal("run with cluster \"a/b\": nil error")
	}
	for _, ln := range []net.Listener{health, metrics} {
		if c, err := net.DialTimeout("tcp", ln.Addr().String(), time.Second); err == nil {
			c.Close()
			t.Errorf("%s still accepts connections after run returned", ln.Addr())
		}
	}
}

func TestClientConfigWiresTelemetry(t *testing.T) {
	cfg := config{ateapi: "ateapi:443", project: "p", cluster: "c", interval: time.Second, snapshotInterval: time.Hour}
	opts, repCfg := clientConfig(cfg, "v1", "abc", nil)
	if opts.EnableTracing || repCfg.Tracer != nil || repCfg.OnTick != nil {
		t.Errorf("telemetry off: EnableTracing %v, Tracer %v, OnTick set %v; want none", opts.EnableTracing, repCfg.Tracer, repCfg.OnTick != nil)
	}
	cfg.enableTracing = true
	opts, repCfg = clientConfig(cfg, "v1", "abc", telemetry.NewReporterMetrics())
	if !opts.EnableTracing || repCfg.Tracer == nil || repCfg.OnTick == nil {
		t.Errorf("telemetry on: EnableTracing %v, Tracer %v, OnTick set %v; want all", opts.EnableTracing, repCfg.Tracer, repCfg.OnTick != nil)
	}
	if opts.ControlAddr != "ateapi:443" || repCfg.Project != "p" || repCfg.Version != "v1" {
		t.Errorf("options %+v, config %+v", opts, repCfg)
	}
}

func get(t *testing.T, url string) string {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s = %d: %s", url, resp.StatusCode, body)
	}
	return string(body)
}

func TestIdentity(t *testing.T) {
	onGKE := func() bool { return true }
	offGKE := func() bool { return false }
	projectID := func(context.Context) (string, error) { return "meta-project", nil }
	attribute := func(_ context.Context, key string) (string, error) {
		switch key {
		case "cluster-name":
			return "meta-cluster", nil
		case "cluster-location":
			return "us-central1", nil
		}
		return "", errors.New("no attribute " + key)
	}
	unreachable := func(context.Context, string) (string, error) { return "", errors.New("metadata server unreachable") }

	for _, tc := range []struct {
		name    string
		in      config
		onGCE   func() bool
		attr    func(context.Context, string) (string, error)
		want    config
		wantErr string
	}{
		{name: "GKE fills what the flags left empty", onGCE: onGKE, attr: attribute,
			want: config{project: "meta-project", cluster: "meta-cluster", location: "us-central1"}},
		{name: "flags win on GKE", in: config{project: "p", cluster: "c"}, onGCE: onGKE, attr: attribute,
			want: config{project: "p", cluster: "c", location: "us-central1"}},
		{name: "all flags set, no metadata read", in: config{project: "p", cluster: "c", location: "l"}, onGCE: onGKE, attr: unreachable,
			want: config{project: "p", cluster: "c", location: "l"}},
		{name: "off GKE the location stays empty", in: config{project: "kind", cluster: "kind"}, onGCE: offGKE, attr: unreachable,
			want: config{project: "kind", cluster: "kind"}},
		{name: "off GKE without a cluster", in: config{project: "kind"}, onGCE: offGKE, attr: unreachable, wantErr: "-project and -cluster"},
		{name: "a VM that is not a GKE node has no location", in: config{project: "p", cluster: "c"}, onGCE: onGKE,
			attr: func(_ context.Context, key string) (string, error) { return "", metadata.NotDefinedError(key) },
			want: config{project: "p", cluster: "c"}},
		{name: "a VM that is not a GKE node needs -cluster", in: config{project: "p"}, onGCE: onGKE,
			attr:    func(_ context.Context, key string) (string, error) { return "", metadata.NotDefinedError(key) },
			wantErr: "cluster-name"},
		{name: "GKE metadata read fails", onGCE: onGKE, attr: unreachable, wantErr: "cluster-name"},
	} {
		cfg := tc.in
		err := identity(context.Background(), &cfg, tc.onGCE, projectID, tc.attr)
		if tc.wantErr != "" {
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("%s: identity = %v, want an error containing %q", tc.name, err, tc.wantErr)
			}
			continue
		}
		if err != nil || cfg != tc.want {
			t.Errorf("%s: identity = %+v, %v; want %+v", tc.name, cfg, err, tc.want)
		}
	}
}

func TestHealthHandler(t *testing.T) {
	ready := false
	h := healthHandler(func() bool { return ready })
	get := func(path string) int {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		return rec.Code
	}
	if got := get("/healthz"); got != http.StatusOK {
		t.Errorf("/healthz = %d", got)
	}
	if got := get("/readyz"); got != http.StatusServiceUnavailable {
		t.Errorf("/readyz before a snapshot = %d, want 503", got)
	}
	ready = true
	if got := get("/readyz"); got != http.StatusOK {
		t.Errorf("/readyz after a snapshot = %d, want 200", got)
	}
}

// TestClientConfigWiresControlTLS checks FS-20: the configuration that
// ate.ControlTLSConfig built goes to the control-plane options.
func TestClientConfigWiresControlTLS(t *testing.T) {
	controlTLS := &tls.Config{ServerName: ate.DefaultControlServerName}
	opts, _ := clientConfig(config{ateapi: "ateapi:443", skipVerify: true, controlTLS: controlTLS}, "v1", "abc", nil)
	if opts.TLSConfig != controlTLS {
		t.Errorf("TLSConfig %p, want %p", opts.TLSConfig, controlTLS)
	}
}

// TestMainVerifiesTheControlPlane checks FS-20 through main. With
// -ateapi-ca-file, the control plane connection completes the TLS handshake
// with a server whose certificate the bundle verifies for
// -ateapi-server-name (default api.ate-system.svc). It never completes it
// with a certificate from another CA or for another name. A missing bundle,
// one with no certificate, or an explicit -skip-verify=true next to it exits
// before dialing. Without -ateapi-ca-file, the default -skip-verify completes
// the handshake with any certificate and logs the warning, and
// -skip-verify=false verifies and logs none.
func TestMainVerifiesTheControlPlane(t *testing.T) {
	if os.Getenv("GO_WANT_ATE_ENV_REPORTER_MAIN") == "1" {
		flag.CommandLine = flag.NewFlagSet("ate-env-reporter", flag.ExitOnError)
		os.Args = strings.Split(os.Getenv("GO_ATE_ENV_REPORTER_ARGS"), "\n")
		main()
		return
	}

	ca := testcerts.NewAuthority(t, "test servicedns")
	other := testcerts.NewAuthority(t, "another CA")
	dir := t.TempDir()
	trust := testcerts.WriteFile(t, dir, "trust-bundle.pem", ca.PEM)
	notPEM := testcerts.WriteFile(t, dir, "not-pem.pem", []byte("not a certificate\n"))
	const otherName = "other.ate-system.svc"
	// main builds its Kubernetes clients before the first tick; the server
	// is a closed port, and the tick reads the control plane first.
	kubeconfig := filepath.Join(dir, "kubeconfig")
	if err := os.WriteFile(kubeconfig, []byte(`apiVersion: v1
kind: Config
clusters: [{name: c, cluster: {server: "https://127.0.0.1:1"}}]
contexts: [{name: c, context: {cluster: c, user: u}}]
users: [{name: u, user: {token: t}}]
current-context: c
`), 0o600); err != nil {
		t.Fatal(err)
	}
	const warning = "WARNING: no -ateapi-ca-file:"

	// run starts main with flags against a TLS listener serving cert. Once
	// main exits or wait ends, it closes the listener and waits for every
	// handshake to finish, then returns the counts of completed and failed
	// handshakes.
	run := func(t *testing.T, cert tls.Certificate, wait time.Duration, flags ...string) (ok, failed, accepted int32, out []byte, exited bool) {
		t.Helper()
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("Listen: %v", err)
		}
		defer lis.Close()
		var nOK, nFailed, nAccepted atomic.Int32
		var handlers sync.WaitGroup
		acceptDone := make(chan struct{})
		cfg := &tls.Config{Certificates: []tls.Certificate{cert}, NextProtos: []string{"h2"}}
		go func() {
			defer close(acceptDone)
			for {
				conn, err := lis.Accept()
				if err != nil {
					return
				}
				nAccepted.Add(1)
				handlers.Add(1)
				go func(c net.Conn) {
					defer handlers.Done()
					defer c.Close()
					_ = c.SetDeadline(time.Now().Add(wait))
					if err := tls.Server(c, cfg).Handshake(); err != nil {
						nFailed.Add(1)
						return
					}
					nOK.Add(1)
				}(conn)
			}
		}()

		ctx, cancel := context.WithTimeout(context.Background(), wait)
		defer cancel()
		args := append([]string{
			"ate-env-reporter",
			"-out-dir=" + t.TempDir(),
			"-project=p", "-cluster=c", "-location=l",
			"-health-listen-addr=127.0.0.1:0",
			"-ateapi=" + lis.Addr().String(),
		}, flags...)
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMainVerifiesTheControlPlane$")
		cmd.Env = append(os.Environ(),
			"GO_WANT_ATE_ENV_REPORTER_MAIN=1",
			"GO_ATE_ENV_REPORTER_ARGS="+strings.Join(args, "\n"),
			"KUBECONFIG="+kubeconfig,
		)
		out, _ = cmd.CombinedOutput()
		exited = ctx.Err() == nil
		// The child can exit before a handler sees its alert: stop
		// accepting, then wait for the handlers (each bounded by wait).
		lis.Close()
		<-acceptDone
		handlers.Wait()
		return nOK.Load(), nFailed.Load(), nAccepted.Load(), out, exited
	}

	t.Run("trusted", func(t *testing.T) {
		ok, _, _, out, _ := run(t, ca.Server(t, ate.DefaultControlServerName), 3*time.Second, "-ateapi-ca-file="+trust)
		if ok == 0 {
			t.Fatalf("no completed handshake with a certificate the bundle verifies; output:\n%s", out)
		}
		if strings.Contains(string(out), warning) {
			t.Fatalf("-ateapi-ca-file logged %q; output:\n%s", warning, out)
		}
	})
	t.Run("another CA", func(t *testing.T) {
		ok, failed, _, out, _ := run(t, other.Server(t, ate.DefaultControlServerName), 3*time.Second, "-ateapi-ca-file="+trust)
		if ok != 0 || failed == 0 {
			t.Fatalf("handshakes: %d completed, %d failed; want 0 completed and at least 1 failed; output:\n%s", ok, failed, out)
		}
	})
	t.Run("another name", func(t *testing.T) {
		ok, failed, _, out, _ := run(t, ca.Server(t, otherName), 3*time.Second, "-ateapi-ca-file="+trust)
		if ok != 0 || failed == 0 {
			t.Fatalf("handshakes: %d completed, %d failed; want 0 completed and at least 1 failed; output:\n%s", ok, failed, out)
		}
	})
	t.Run("-ateapi-server-name", func(t *testing.T) {
		ok, _, _, out, _ := run(t, ca.Server(t, otherName), 3*time.Second, "-ateapi-ca-file="+trust, "-ateapi-server-name="+otherName)
		if ok == 0 {
			t.Fatalf("no completed handshake with a certificate for -ateapi-server-name; output:\n%s", out)
		}
	})
	for name, flags := range map[string][]string{
		"bundle with no certificate":            {"-ateapi-ca-file=" + notPEM},
		"missing bundle":                        {"-ateapi-ca-file=" + filepath.Join(dir, "missing.pem")},
		"explicit -skip-verify=true next to it": {"-ateapi-ca-file=" + trust, "-skip-verify=true"},
	} {
		t.Run(name, func(t *testing.T) {
			_, _, accepted, out, exited := run(t, ca.Server(t, ate.DefaultControlServerName), 5*time.Second, flags...)
			if !exited || !strings.Contains(string(out), "control plane TLS") {
				t.Fatalf("want main to exit with a control plane TLS error; exited=%v output:\n%s", exited, out)
			}
			if accepted != 0 {
				t.Fatalf("control-plane listener accepted %d connection(s), want 0", accepted)
			}
		})
	}
	t.Run("no bundle skips verification and warns", func(t *testing.T) {
		ok, _, _, out, _ := run(t, other.Server(t, ate.DefaultControlServerName), 3*time.Second)
		if ok == 0 {
			t.Fatalf("no completed handshake under the default -skip-verify; output:\n%s", out)
		}
		if !strings.Contains(string(out), warning) {
			t.Fatalf("output lacks %q; output:\n%s", warning, out)
		}
	})
	t.Run("no bundle with -skip-verify=false verifies and does not warn", func(t *testing.T) {
		ok, _, _, out, _ := run(t, other.Server(t, ate.DefaultControlServerName), 3*time.Second, "-skip-verify=false")
		if ok != 0 {
			t.Fatalf("%d completed handshake(s) with an unknown CA under -skip-verify=false; output:\n%s", ok, out)
		}
		if strings.Contains(string(out), warning) {
			t.Fatalf("-skip-verify=false logged %q; output:\n%s", warning, out)
		}
	})
}
