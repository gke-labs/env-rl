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
	"flag"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gke-labs/env-rl/internal/apiservice"
	"github.com/gke-labs/env-rl/internal/ate"
	"github.com/gke-labs/env-rl/internal/internaltest/fakecontrol"
	"github.com/gke-labs/env-rl/internal/internaltest/testcerts"
	"github.com/gke-labs/env-rl/internal/portproxy"
	ateenvv1alpha "github.com/gke-labs/env-rl/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
)

// TestAtespacesFlag checks the parse that -port-proxy-atespaces and
// -list-environments-atespaces share.
func TestAtespacesFlag(t *testing.T) {
	maxLabel := strings.Repeat("a", 63)
	for in, want := range map[string][]string{
		"ate-env":            {"ate-env"},
		"a":                  {"a"},
		maxLabel:             {maxLabel},
		" ate-env , team-a ": {"ate-env", "team-a"},
		"*":                  nil,
		" * ":                nil,
	} {
		if got, err := atespacesFlag("port-proxy-atespaces", in); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("atespacesFlag(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	// An empty value must not mean "any atespace", "*" cannot be combined
	// with names, and each name must be a DNS label. The error names the flag.
	for _, in := range []string{"", " ", ",", " , ", "ate-env,*", "*,ate-env", "Team_A", "team_a", "-team", "team-", "ate-env,Team_A", strings.Repeat("a", 64)} {
		got, err := atespacesFlag("list-environments-atespaces", in)
		if err == nil || !strings.Contains(err.Error(), "-list-environments-atespaces") {
			t.Errorf("atespacesFlag(%q) = %q, %v; want an error that names the flag", in, got, err)
		}
	}
	// AE-11: without the flag, ListEnvironments reads the default atespace alone.
	if got, err := atespacesFlag("list-environments-atespaces", listEnvironmentsAtespacesDefault); err != nil || !reflect.DeepEqual(got, []string{ate.DefaultAtespace}) {
		t.Errorf("the default of -list-environments-atespaces parses to %q, %v; want the default atespace alone", got, err)
	}
}

func TestIsLoopbackAddr(t *testing.T) {
	cases := []struct {
		addr string
		want bool
	}{
		{"127.0.0.1:7777", true},
		{"localhost:7777", true},
		{"[::1]:7777", true},
		{"0.0.0.0:7777", false},
		{":7777", false},
		{"10.0.0.5:7777", false},
	}
	for _, tc := range cases {
		if got := isLoopbackAddr(tc.addr); got != tc.want {
			t.Errorf("isLoopbackAddr(%q) = %v, want %v", tc.addr, got, tc.want)
		}
	}
}

type stubEnvironments struct {
	ateenvv1alpha.UnimplementedEnvironmentServiceServer
}

func (stubEnvironments) GetEnvironment(context.Context, *ateenvv1alpha.GetEnvironmentRequest) (*ateenvv1alpha.GetEnvironmentResponse, error) {
	return &ateenvv1alpha.GetEnvironmentResponse{}, nil
}

// The API's interceptor chain authenticates before it checks for unknown
// fields, so an unauthenticated caller learns nothing from that check.
func TestGRPCServerOptionsAuthenticateBeforeUnknownFieldCheck(t *testing.T) {
	auth, err := apiservice.NewBearerAuth("tok")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		auth    *apiservice.Authenticator
		token   string
		unknown bool
		want    codes.Code
	}{
		{"no token, unknown field", apiservice.NewAuthenticator(auth, nil, false, nil, nil), "", true, codes.Unauthenticated},
		{"token, unknown field", apiservice.NewAuthenticator(auth, nil, false, nil, nil), "tok", true, codes.InvalidArgument},
		{"token, clean request", apiservice.NewAuthenticator(auth, nil, false, nil, nil), "tok", false, codes.OK},
		{"auth off, unknown field", apiservice.NewAuthenticator(nil, nil, false, nil, nil), "", true, codes.InvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := grpc.NewServer(grpcServerOptions(tc.auth, nil, nil, false)...)
			ateenvv1alpha.RegisterEnvironmentServiceServer(srv, stubEnvironments{})
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			go srv.Serve(lis)
			defer srv.Stop()
			conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()

			req := &ateenvv1alpha.GetEnvironmentRequest{Id: "e1"}
			if tc.unknown {
				req.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 1))
			}
			ctx := context.Background()
			if tc.token != "" {
				ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+tc.token)
			}
			_, err = ateenvv1alpha.NewEnvironmentServiceClient(conn).GetEnvironment(ctx, req)
			if got := status.Code(err); got != tc.want {
				t.Errorf("code = %v (%v), want %v", got, err, tc.want)
			}
		})
	}
}

func TestServiceHostNames(t *testing.T) {
	files := func(m map[string]string) func(string) ([]byte, error) {
		return func(p string) ([]byte, error) {
			if v, ok := m[p]; ok {
				return []byte(v), nil
			}
			return nil, os.ErrNotExist
		}
	}
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }
	kubelet := "search team-env.svc.corp.k8s svc.corp.k8s corp.k8s\nnameserver 10.0.0.10\n"

	for _, tc := range []struct {
		name    string
		service string
		files   map[string]string
		env     map[string]string
		want    []string
	}{
		{"resolv.conf gives namespace and domain", "ate-env-api", map[string]string{resolvConfPath: kubelet}, map[string]string{"POD_NAMESPACE": "other"},
			[]string{"ate-env-api", "ate-env-api.team-env", "ate-env-api.team-env.svc", "ate-env-api.team-env.svc.corp.k8s"}},
		{"POD_NAMESPACE without a cluster search list", "ate-env-api", map[string]string{resolvConfPath: "nameserver 1.1.1.1\n"}, map[string]string{"POD_NAMESPACE": "team-env"},
			[]string{"ate-env-api", "ate-env-api.team-env", "ate-env-api.team-env.svc"}},
		{"ServiceAccount namespace file", "ate-env-api", map[string]string{podNamespacePath: "team-env\n"}, nil,
			[]string{"ate-env-api", "ate-env-api.team-env", "ate-env-api.team-env.svc"}},
		{"outside a cluster", "ate-env-api", nil, nil, []string{"ate-env-api"}},
		{"disabled", "", map[string]string{resolvConfPath: kubelet}, nil, nil},
	} {
		got := serviceHostNames(tc.service, files(tc.files), env(tc.env))
		if !slices.Equal(got, tc.want) {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.want)
		}
	}
}

// The port proxy reads actor states through the API server, so a crashed or
// deleted environment fails at once, and checks callers with the API's
// token.
func TestPortProxyOptionsWiresStateReadAndAuth(t *testing.T) {
	control := fakecontrol.New()
	controlAddr, stop, err := control.Serve()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stop)
	client, err := ate.New(ate.Options{ControlAddr: controlAddr, RouterAddr: "127.0.0.1:1", SkipVerify: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	auth, err := apiservice.NewBearerAuth("s3cret")
	if err != nil {
		t.Fatal(err)
	}

	opts := portProxyOptions(portproxy.Options{ConnectAddr: "router:8444"}, apiservice.New(client, "127.0.0.1:1", ""), apiservice.NewAuthenticator(auth, nil, false, nil, nil), nil)
	if opts.ConnectAddr != "router:8444" {
		t.Errorf("ConnectAddr = %q, want the base options kept", opts.ConnectAddr)
	}
	if opts.ActorState == nil {
		t.Fatal("ActorState is not set: a crashed environment's port-proxy request would wait out the wake budget")
	}
	if _, err := opts.ActorState(context.Background(), "ate-env", "missing"); status.Code(err) != codes.NotFound {
		t.Errorf("ActorState of a missing environment: %v, want NotFound from the control plane", err)
	}
	if opts.Wake == nil {
		t.Fatal("Wake is not set: a request with X-Env-Wake-Wait would not be held")
	}
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	if opts.Authenticate == nil {
		t.Fatal("Authenticate is not set")
	}
	if p, err := opts.Authenticate(req, "Bearer s3cret"); err != nil || p != apiservice.PrincipalStaticToken {
		t.Errorf("Authenticate with the token = %q, %v; want %q", p, err, apiservice.PrincipalStaticToken)
	}
	if _, err := opts.Authenticate(req, "Bearer wrong"); err == nil {
		t.Error("Authenticate accepts a wrong token")
	}
	if opts.CheckForwardedAuthorization == nil || opts.CheckForwardedAuthorization("Bearer s3cret") == nil {
		t.Error("CheckForwardedAuthorization does not refuse the API's token")
	}
	noAuth := portProxyOptions(portproxy.Options{}, apiservice.New(client, "127.0.0.1:1", ""), apiservice.NewAuthenticator(nil, nil, false, nil, nil), nil)
	if noAuth.Authenticate != nil || noAuth.AuthenticateCapability != nil || noAuth.CheckForwardedAuthorization != nil || noAuth.Authorize != nil {
		t.Error("caller or policy checks set without authenticators or -authz-policy-file")
	}
	policy := testcerts.WriteFile(t, t.TempDir(), "policy.yaml", []byte("bindings: [{members: [anonymous], atespaces: [ate-env]}]\n"))
	authz, err := apiservice.NewAuthorizer(policy, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	noAuthWithPolicy := portProxyOptions(portproxy.Options{}, apiservice.New(client, "127.0.0.1:1", ""), apiservice.NewAuthenticator(nil, nil, false, nil, nil), authz)
	if noAuthWithPolicy.Authenticate != nil || noAuthWithPolicy.AuthenticateCapability != nil || noAuthWithPolicy.CheckForwardedAuthorization != nil {
		t.Error("caller checks set without an authenticator")
	}
	if noAuthWithPolicy.Authorize == nil {
		t.Error("Authorize is not set when -authz-policy-file is set without an authenticator")
	}
	withAuthAndPolicy := portProxyOptions(portproxy.Options{}, apiservice.New(client, "127.0.0.1:1", ""), apiservice.NewAuthenticator(auth, nil, false, nil, nil), authz)
	if withAuthAndPolicy.Authenticate == nil || withAuthAndPolicy.Authorize == nil {
		t.Error("Authenticate and Authorize must both be set when an authenticator and -authz-policy-file are set")
	}
}

// TestCheckPortProxyHostSuffix: a host suffix that cannot work is an error of
// the start (PP-13). The suffix must not cover a name of the API: localhost,
// a Service name or a name of --allowed-hosts. A suffix with the port proxy
// off (--atenet-connect empty) would start and then answer the Host check's
// 403 for each name under it.
func TestCheckPortProxyHostSuffix(t *testing.T) {
	service := []string{"ate-env-api", "ate-env-api.ate-env", "ate-env-api.ate-env.svc", "ate-env-api.ate-env.svc.cluster.local"}
	allowed := []string{"lb.internal.example", "*.corp.example"}
	const connect = "atenet-router.ate-system.svc.cluster.local:8444"
	for _, tc := range []struct {
		suffix, connect string
		service         []string
		allowed         []string
		wantErr         string
	}{
		{"", connect, service, allowed, ""},
		// The form is off: the port proxy can be off too.
		{"", "", service, allowed, ""},
		{"ports.example", connect, service, allowed, ""},
		{"ports.internal.example", connect, service, allowed, ""},
		{"ports.example", connect, nil, nil, ""},
		// The port proxy is off: nothing serves the names under the suffix.
		{"ports.example", "", service, allowed, "--atenet-connect"},
		{"ports.example", "", nil, nil, "--atenet-connect"},
		// A name of the API, or a name above one.
		{"ate-env.svc", connect, service, allowed, "ate-env-api.ate-env.svc"},
		{"svc.cluster.local", connect, service, allowed, "ate-env-api.ate-env.svc.cluster.local"},
		{"internal.example", connect, service, allowed, "lb.internal.example"},
		{"corp.example", connect, service, allowed, "*.corp.example"},
		{"ate-env.svc", connect, nil, allowed, ""}, // no Service names known: nothing to cover
		// Not a domain name of two labels or more.
		{"localhost", connect, service, allowed, "one label"},
		{"com", connect, nil, nil, "one label"},
		{"https://ports.example", connect, service, allowed, "not a domain name"},
		// A wrong suffix is named also when the port proxy is off.
		{"com", "", nil, nil, "one label"},
	} {
		err := checkPortProxyHostSuffix(tc.suffix, tc.connect, tc.service, tc.allowed)
		switch {
		case tc.wantErr == "" && err != nil:
			t.Errorf("checkPortProxyHostSuffix(%q, %q) = %v, want no error", tc.suffix, tc.connect, err)
		case tc.wantErr != "" && err == nil:
			t.Errorf("checkPortProxyHostSuffix(%q, %q) = nil, want an error with %q", tc.suffix, tc.connect, tc.wantErr)
		case tc.wantErr != "" && !strings.Contains(err.Error(), tc.wantErr):
			t.Errorf("checkPortProxyHostSuffix(%q, %q) = %v, want an error with %q", tc.suffix, tc.connect, err, tc.wantErr)
		case err != nil && !strings.Contains(err.Error(), "--port-proxy-host-suffix"):
			t.Errorf("checkPortProxyHostSuffix(%q, %q) = %v, want the flag name in the error", tc.suffix, tc.connect, err)
		}
	}
}

// TestResolveGuestRPCOptions checks WF-9 (-router-pool-size and -reactive-wake
// flag precedence over environment variables and invalid value rejection).
func TestResolveGuestRPCOptions(t *testing.T) {
	cases := []struct {
		name         string
		args         []string
		env          map[string]string
		wantPoolSize int
		wantReactive bool
		wantErr      bool
	}{
		{
			name:         "defaults when unset",
			wantPoolSize: 4,
			wantReactive: false,
		},
		{
			name: "environment variables opt out when flags are omitted",
			env: map[string]string{
				"ATE_ENV_ROUTER_POOL_SIZE": "0",
				"ATE_ENV_REACTIVE_WAKE":    "false",
			},
			wantPoolSize: 0,
			wantReactive: false,
		},
		{
			name: "environment variables apply when flags are omitted",
			env: map[string]string{
				"ATE_ENV_ROUTER_POOL_SIZE": "8",
				"ATE_ENV_REACTIVE_WAKE":    "true",
			},
			wantPoolSize: 8,
			wantReactive: true,
		},
		{
			name: "explicit flags override environment variables",
			args: []string{"-router-pool-size=0", "-reactive-wake=false"},
			env: map[string]string{
				"ATE_ENV_ROUTER_POOL_SIZE": "16",
				"ATE_ENV_REACTIVE_WAKE":    "true",
			},
			wantPoolSize: 0,
			wantReactive: false,
		},
		{
			name: "explicit positive flags override conflicting environment variables",
			args: []string{"-router-pool-size=4", "-reactive-wake=true"},
			env: map[string]string{
				"ATE_ENV_ROUTER_POOL_SIZE": "bad-when-ignored",
				"ATE_ENV_REACTIVE_WAKE":    "false",
			},
			wantPoolSize: 4,
			wantReactive: true,
		},
		{
			name:    "invalid ATE_ENV_ROUTER_POOL_SIZE fails",
			env:     map[string]string{"ATE_ENV_ROUTER_POOL_SIZE": "abc"},
			wantErr: true,
		},
		{
			name:    "negative ATE_ENV_ROUTER_POOL_SIZE fails",
			env:     map[string]string{"ATE_ENV_ROUTER_POOL_SIZE": "-2"},
			wantErr: true,
		},
		{
			name:    "negative -router-pool-size flag fails",
			args:    []string{"-router-pool-size=-1"},
			wantErr: true,
		},
		{
			name:    "invalid ATE_ENV_REACTIVE_WAKE fails",
			env:     map[string]string{"ATE_ENV_REACTIVE_WAKE": "not-a-bool"},
			wantErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fs := flag.NewFlagSet("test", flag.ContinueOnError)
			fs.SetOutput(io.Discard)
			poolFlag := fs.Int("router-pool-size", defaultRouterPoolSize, "")
			reactiveFlag := fs.Bool("reactive-wake", defaultReactiveWake, "")
			if err := fs.Parse(tc.args); err != nil {
				t.Fatalf("fs.Parse(%v): %v", tc.args, err)
			}
			getenv := func(k string) string { return tc.env[k] }
			gotPool, gotReactive, err := resolveGuestRPCOptions(fs, *poolFlag, *reactiveFlag, getenv)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("resolveGuestRPCOptions(%v, %v) = (%d, %v, nil), want error", tc.args, tc.env, gotPool, gotReactive)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveGuestRPCOptions(%v, %v) unexpected error: %v", tc.args, tc.env, err)
			}
			if gotPool != tc.wantPoolSize || gotReactive != tc.wantReactive {
				t.Errorf("resolveGuestRPCOptions(%v, %v) = (%d, %v), want (%d, %v)",
					tc.args, tc.env, gotPool, gotReactive, tc.wantPoolSize, tc.wantReactive)
			}
		})
	}
}

// TestResolveStreamOutputResume checks RS-33 (-stream-output-resume and
// ATE_ENV_STREAM_OUTPUT_RESUME precedence, whitespace trimming, and invalid
// value rejection).
func TestResolveStreamOutputResume(t *testing.T) {
	cases := []struct {
		name    string
		args    []string
		env     map[string]string
		want    bool
		wantErr bool
	}{
		{name: "default off"},
		{name: "env true", env: map[string]string{"ATE_ENV_STREAM_OUTPUT_RESUME": "true"}, want: true},
		{name: "env false", env: map[string]string{"ATE_ENV_STREAM_OUTPUT_RESUME": "false"}, want: false},
		{name: "whitespace-padded env true", env: map[string]string{"ATE_ENV_STREAM_OUTPUT_RESUME": "  true\t"}, want: true},
		{name: "whitespace-only env uses default", env: map[string]string{"ATE_ENV_STREAM_OUTPUT_RESUME": "   "}, want: false},
		{name: "flag false overrides env true", args: []string{"-stream-output-resume=false"}, env: map[string]string{"ATE_ENV_STREAM_OUTPUT_RESUME": "true"}, want: false},
		{name: "flag true overrides env false", args: []string{"-stream-output-resume=true"}, env: map[string]string{"ATE_ENV_STREAM_OUTPUT_RESUME": "false"}, want: true},
		{name: "explicit flag false overrides invalid env", args: []string{"-stream-output-resume=false"}, env: map[string]string{"ATE_ENV_STREAM_OUTPUT_RESUME": "not-a-bool"}, want: false},
		{name: "explicit flag true overrides invalid env", args: []string{"-stream-output-resume=true"}, env: map[string]string{"ATE_ENV_STREAM_OUTPUT_RESUME": "not-a-bool"}, want: true},
		{name: "invalid env fails", env: map[string]string{"ATE_ENV_STREAM_OUTPUT_RESUME": "not-a-bool"}, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fs := flag.NewFlagSet("test", flag.ContinueOnError)
			fs.SetOutput(io.Discard)
			resumeFlag := fs.Bool("stream-output-resume", false, "")
			if err := fs.Parse(tc.args); err != nil {
				t.Fatalf("fs.Parse(%v): %v", tc.args, err)
			}
			got, err := resolveStreamOutputResume(fs, *resumeFlag, func(k string) string { return tc.env[k] })
			if tc.wantErr {
				if err == nil {
					t.Fatalf("resolveStreamOutputResume(%v, %v) = (%v, nil), want error", tc.args, tc.env, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveStreamOutputResume(%v, %v) unexpected error: %v", tc.args, tc.env, err)
			}
			if got != tc.want {
				t.Errorf("resolveStreamOutputResume(%v, %v) = %v, want %v", tc.args, tc.env, got, tc.want)
			}
		})
	}
}

// TestMainExitsOnBadRouterPoolSizeBeforeControlPlane checks that main rejects
// an invalid -router-pool-size before dialing or waiting on the control plane.
func TestMainExitsOnBadRouterPoolSizeBeforeControlPlane(t *testing.T) {
	if os.Getenv("GO_WANT_ATE_ENV_API_MAIN") == "1" {
		flag.CommandLine = flag.NewFlagSet("ate-env-api", flag.ExitOnError)
		os.Args = strings.Split(os.Getenv("GO_ATE_ENV_API_ARGS"), "\n")
		main()
		return
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer lis.Close()

	var accepted atomic.Int32
	done := make(chan struct{})
	defer close(done)
	go func() {
		for {
			conn, err := lis.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			go func(c net.Conn) {
				<-done
				_ = c.Close()
			}(conn)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	args := []string{
		"ate-env-api",
		"-listen=127.0.0.1:0",
		"-ateapi=" + lis.Addr().String(),
		"-skip-verify=true",
		"-router-pool-size=-1",
	}
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMainExitsOnBadRouterPoolSizeBeforeControlPlane$")
	cmd.Env = append(os.Environ(),
		"GO_WANT_ATE_ENV_API_MAIN=1",
		"GO_ATE_ENV_API_ARGS="+strings.Join(args, "\n"),
	)
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("main hung waiting on control plane: %v\noutput:\n%s", ctx.Err(), out)
	}
	if err == nil {
		t.Fatalf("main exited 0 with -router-pool-size=-1; output:\n%s", out)
	}
	if !strings.Contains(string(out), "-router-pool-size must be >= 0") {
		t.Fatalf("expected -router-pool-size range error in output, got:\n%s", out)
	}
	if got := accepted.Load(); got != 0 {
		t.Fatalf("control-plane listener accepted %d connection(s) before -router-pool-size was rejected, want 0", got)
	}
}

// TestMainDefaultGuestRPCOptions checks WF-9 through main(): the options that
// main starts with when -router-pool-size, -reactive-wake and their
// environment variables are unset or blank, and with each opt-out and opt-in.
func TestMainDefaultGuestRPCOptions(t *testing.T) {
	if runAsMain() {
		return
	}

	cases := []struct {
		name     string
		args     []string
		pool     string
		reactive string
		want     string
	}{
		{name: "unset", want: "router_pool_size=4 reactive_wake=false"},
		{name: "blank variables", pool: "  ", reactive: "\t", want: "router_pool_size=4 reactive_wake=false"},
		{name: "variables", pool: "0", reactive: "true", want: "router_pool_size=0 reactive_wake=true"},
		{
			name: "flags override variables", pool: "8", reactive: "true",
			args: []string{"-router-pool-size=3", "-reactive-wake=false"},
			want: "router_pool_size=3 reactive_wake=false",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// An empty variable reads as unset.
			t.Setenv("ATE_ENV_ROUTER_POOL_SIZE", tc.pool)
			t.Setenv("ATE_ENV_REACTIVE_WAKE", tc.reactive)
			p := startMain(t, append([]string{"-listen=127.0.0.1:0", "-ateapi=" + startControl(t)}, tc.args...)...)
			if out := p.logs(); !strings.Contains(out, tc.want) {
				t.Fatalf("startup log has no %q:\n%s", tc.want, out)
			}
		})
	}
}

// TestMainRefusesBadReactiveWakeVariable checks WF-9 through main(): an
// ATE_ENV_REACTIVE_WAKE that is not a boolean ends main before it dials the
// control plane.
func TestMainRefusesBadReactiveWakeVariable(t *testing.T) {
	if runAsMain() {
		return
	}
	t.Setenv("ATE_ENV_REACTIVE_WAKE", "not-a-bool")
	if out := exitMain(t, "-listen=127.0.0.1:0"); !strings.Contains(out, `ATE_ENV_REACTIVE_WAKE="not-a-bool"`) {
		t.Fatalf("output does not name the variable:\n%s", out)
	}
}

// TestMainRefusesPositionalArguments checks WF-9 through main(): main ends
// before it dials the control plane when an argument is not a flag. The flag package stops
// at such an argument, so "-reactive-wake false" would turn the setting on
// and drop each flag after it, -authz-policy-file included.
func TestMainRefusesPositionalArguments(t *testing.T) {
	if runAsMain() {
		return
	}
	out := exitMain(t, "-listen=127.0.0.1:0", "-reactive-wake", "false", "-authz-policy-file=/does-not-exist.yaml")
	if !strings.Contains(out, `unexpected argument "false"`) || !strings.Contains(out, "-flag=false") {
		t.Fatalf("output does not name the argument and the -flag=false form:\n%s", out)
	}
}

// TestMainVerifiesTheControlPlane checks AE-14 and AE-16 through main: with
// -ateapi-ca-file, the control plane connection completes the TLS handshake
// with a server whose certificate the bundle verifies, never completes it
// with one from another CA, and a missing bundle exits before dialing.
// Without -ateapi-ca-file, the default -skip-verify completes the handshake
// with any certificate and logs the warning; -skip-verify=false verifies and
// logs none, as -ateapi-ca-file does.
func TestMainVerifiesTheControlPlane(t *testing.T) {
	if os.Getenv("GO_WANT_ATE_ENV_API_MAIN") == "1" {
		flag.CommandLine = flag.NewFlagSet("ate-env-api", flag.ExitOnError)
		os.Args = strings.Split(os.Getenv("GO_ATE_ENV_API_ARGS"), "\n")
		main()
		return
	}

	ca := testcerts.NewAuthority(t, "test servicedns")
	other := testcerts.NewAuthority(t, "another CA")
	dir := t.TempDir()
	trust := testcerts.WriteFile(t, dir, "trust-bundle.pem", ca.PEM)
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
			"ate-env-api",
			"-listen=127.0.0.1:0",
			"-ateapi=" + lis.Addr().String(),
		}, flags...)
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMainVerifiesTheControlPlane$")
		cmd.Env = append(os.Environ(),
			"GO_WANT_ATE_ENV_API_MAIN=1",
			"GO_ATE_ENV_API_ARGS="+strings.Join(args, "\n"),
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
	t.Run("missing bundle", func(t *testing.T) {
		_, _, accepted, out, exited := run(t, ca.Server(t, ate.DefaultControlServerName), 5*time.Second, "-ateapi-ca-file="+filepath.Join(dir, "missing.pem"))
		if !exited || !strings.Contains(string(out), "control plane TLS") {
			t.Fatalf("want main to exit with a control plane TLS error; exited=%v output:\n%s", exited, out)
		}
		if accepted != 0 {
			t.Fatalf("control-plane listener accepted %d connection(s), want 0", accepted)
		}
	})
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

// TestEG23DefaultEgressPolicyFile checks EG-23: --default-egress-policy-file
// is read as the protobuf JSON of an EgressPolicy with the checks of EG-3,
// each refusal names the flag, and a policy with no rules is accepted. With a
// refused file, main exits before its first call to the control plane.
func TestEG23DefaultEgressPolicyFile(t *testing.T) {
	if os.Getenv("GO_WANT_ATE_ENV_API_MAIN") == "1" {
		flag.CommandLine = flag.NewFlagSet("ate-env-api", flag.ExitOnError)
		os.Args = strings.Split(os.Getenv("GO_ATE_ENV_API_ARGS"), "\n")
		main()
		return
	}

	dir := t.TempDir()
	write := func(name, content string) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}

	for name, tc := range map[string]struct {
		path string
		want string // in the error
	}{
		"missing file":          {filepath.Join(dir, "nope.json"), "no such file"},
		"empty file":            {write("empty.json", ""), "not the protobuf JSON"},
		"not JSON":              {write("text.json", "allow pypi.org"), "not the protobuf JSON"},
		"unknown field":         {write("unknown.json", `{"rules": [], "mode": "open"}`), "mode"},
		"invalid rule":          {write("upper.json", `{"rules": [{"https": {"hostnames": ["PyPI.org"]}}]}`), "rules[0].https.hostnames"},
		"rule with no protocol": {write("noproto.json", `{"rules": [{}]}`), "rules[0]"},
		"tie of two rules":      {write("tie.json", `{"rules": [{"https": {"hostnames": ["pypi.org"]}}, {"tls_passthrough": {"hostnames": ["pypi.org"], "ports": {"numbers": [443]}}}]}`), "tie"},
	} {
		policy, err := loadDefaultEgressPolicy(tc.path, os.ReadFile)
		if err == nil || policy != nil {
			t.Errorf("%s: policy = %v, err = %v; want an error and no policy", name, policy, err)
			continue
		}
		if !strings.Contains(err.Error(), "--default-egress-policy-file") || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want one that names --default-egress-policy-file and %q", name, err, tc.want)
		}
	}

	// No flag: no default, and no read.
	policy, err := loadDefaultEgressPolicy("", func(string) ([]byte, error) {
		t.Error("read a file without the flag")
		return nil, nil
	})
	if policy != nil || err != nil {
		t.Errorf("without the flag: policy = %v, err = %v; want neither", policy, err)
	}

	// A policy with no rules is a default: it denies all egress.
	for name, content := range map[string]string{"no rules": `{"rules": []}`, "empty object": `{}`} {
		policy, err := loadDefaultEgressPolicy(write("deny.json", content), os.ReadFile)
		if err != nil || policy == nil || len(policy.GetRules()) != 0 {
			t.Errorf("%s: policy = %v, err = %v; want a policy with no rules", name, policy, err)
		}
	}

	policy, err = loadDefaultEgressPolicy(write("pypi.json", `{"rules": [{"tls_passthrough": {"hostnames": ["pypi.org", "files.pythonhosted.org"], "ports": {"numbers": [443]}}}]}`), os.ReadFile)
	if err != nil {
		t.Fatalf("a valid policy: %v", err)
	}
	rule := policy.GetRules()[0].GetTlsPassthrough()
	if !slices.Equal(rule.GetHostnames(), []string{"pypi.org", "files.pythonhosted.org"}) || !slices.Equal(rule.GetPorts().GetNumbers(), []int32{443}) {
		t.Errorf("a valid policy: rule = %v, want the file's hostnames on 443", rule)
	}

	// main: a refused file ends the process before the control plane is called.
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer lis.Close()
	var accepted atomic.Int32
	go func() {
		for {
			conn, err := lis.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			_ = conn.Close()
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	args := []string{
		"ate-env-api",
		"-listen=127.0.0.1:0",
		"-ateapi=" + lis.Addr().String(),
		"-default-egress-policy-file=" + write("bad.json", `{"rules": [{"https": {"hostnames": ["PyPI.org"]}}]}`),
	}
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestEG23DefaultEgressPolicyFile$")
	cmd.Env = append(os.Environ(),
		"GO_WANT_ATE_ENV_API_MAIN=1",
		"GO_ATE_ENV_API_ARGS="+strings.Join(args, "\n"),
	)
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("main hung: %v\noutput:\n%s", ctx.Err(), out)
	}
	if err == nil {
		t.Fatalf("main exited 0 with a refused default egress policy; output:\n%s", out)
	}
	if !strings.Contains(string(out), "--default-egress-policy-file") {
		t.Fatalf("output does not name --default-egress-policy-file:\n%s", out)
	}
	if got := accepted.Load(); got != 0 {
		t.Fatalf("the control plane listener accepted %d connection(s) before the file was refused, want 0", got)
	}
}

// TestTG2DerivedTemplatesPerAtespaceFlag checks TG-1 and TG-2 in main: a
// negative --derived-templates-per-atespace exits before dialing the control
// plane, 0 lists no templates, and a positive value enforces the quota.
func TestTG2DerivedTemplatesPerAtespaceFlag(t *testing.T) {
	if runAsMain() {
		return
	}

	out := exitMain(t, "-listen=127.0.0.1:0", "--derived-templates-per-atespace=-1")
	if !strings.Contains(out, "--derived-templates-per-atespace") || !strings.Contains(out, "want 0 or more") {
		t.Fatalf("negative flag output = %q, want --derived-templates-per-atespace and 'want 0 or more'", out)
	}

	control := fakecontrol.New()
	control.AddTemplate(&ateapipb.ActorTemplate{
		Metadata: &ateapipb.ResourceMetadata{Atespace: ate.DefaultAtespace, Name: apiservice.DefaultTemplate},
		Containers: []*ateapipb.Container{{
			Name:  "guest",
			Image: "example.com/ate-env-guest@sha256:" + strings.Repeat("a", 64),
		}},
	})
	controlAddr, stopControl, err := control.Serve()
	if err != nil {
		t.Fatalf("control.Serve: %v", err)
	}
	t.Cleanup(stopControl)

	dial := func(addr string) ateenvv1alpha.EnvironmentServiceClient {
		t.Helper()
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatalf("grpc.NewClient(%s): %v", addr, err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return ateenvv1alpha.NewEnvironmentServiceClient(conn)
	}

	// 0 sets no limit and makes no ListActorTemplates call.
	unlimited := startMain(t, "-listen=127.0.0.1:0", "-ateapi="+controlAddr, "--derived-templates-per-atespace=0")
	if _, err := dial(unlimited.addr).EnsureImageTemplate(t.Context(), &ateenvv1alpha.EnsureImageTemplateRequest{
		RootfsImage: "example.com/task@sha256:" + strings.Repeat("1", 64),
	}); err != nil {
		t.Fatalf("EnsureImageTemplate with limit 0: %v", err)
	}
	if got := control.ListTemplateCalls(); got != 0 {
		t.Fatalf("ListActorTemplates calls with limit 0 = %d, want 0", got)
	}

	// 1 refuses a second derived template in the same atespace.
	limited := startMain(t, "-listen=127.0.0.1:0", "-ateapi="+controlAddr, "--derived-templates-per-atespace=1")
	_, err = dial(limited.addr).EnsureImageTemplate(t.Context(), &ateenvv1alpha.EnsureImageTemplateRequest{
		RootfsImage: "example.com/task@sha256:" + strings.Repeat("2", 64),
	})
	if got := status.Code(err); got != codes.ResourceExhausted {
		t.Fatalf("EnsureImageTemplate with limit 1: code = %v (%v), want ResourceExhausted", got, err)
	}
}

// TestSN11MaxSnapshotsPerAtespaceFlag checks SN-11 in main: a negative
// -max-snapshots-per-atespace exits before dialing the control plane, 0 calls
// no ListTags, and a positive value enforces the quota with the store off.
func TestSN11MaxSnapshotsPerAtespaceFlag(t *testing.T) {
	if runAsMain() {
		return
	}

	out := exitMain(t, "-listen=127.0.0.1:0", "-max-snapshots-per-atespace=-1")
	if !strings.Contains(out, "-max-snapshots-per-atespace") || !strings.Contains(out, "want 0 or more") {
		t.Fatalf("negative flag output = %q, want -max-snapshots-per-atespace and 'want 0 or more'", out)
	}

	control := fakecontrol.New()
	control.AddTemplate(&ateapipb.ActorTemplate{
		Metadata: &ateapipb.ResourceMetadata{Atespace: ate.DefaultAtespace, Name: apiservice.DefaultTemplate, Uid: "tmpl-uid-1"},
		Containers: []*ateapipb.Container{{
			Name:  "guest",
			Image: "example.com/ate-env-guest@sha256:" + strings.Repeat("a", 64),
		}},
	})
	controlAddr, stopControl, err := control.Serve()
	if err != nil {
		t.Fatalf("control.Serve: %v", err)
	}
	t.Cleanup(stopControl)

	dial := func(addr string) ateenvv1alpha.EnvironmentServiceClient {
		t.Helper()
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatalf("grpc.NewClient(%s): %v", addr, err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return ateenvv1alpha.NewEnvironmentServiceClient(conn)
	}

	// 0 sets no limit and makes no ListTags call.
	unlimited := startMain(t, "-listen=127.0.0.1:0", "-ateapi="+controlAddr, "-max-snapshots-per-atespace=0")
	uc := dial(unlimited.addr)
	if _, err := uc.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
		t.Fatalf("CreateEnvironment: %v", err)
	}
	if _, err := uc.CreateSnapshot(t.Context(), &ateenvv1alpha.CreateSnapshotRequest{Id: "snap-1", SourceEnvironmentId: "src"}); err != nil {
		t.Fatalf("CreateSnapshot with limit 0: %v", err)
	}
	if got := control.TagLists(); got != 0 {
		t.Fatalf("ListTags calls with limit 0 = %d, want 0", got)
	}

	// 1 refuses a second snapshot in the same atespace.
	limited := startMain(t, "-listen=127.0.0.1:0", "-ateapi="+controlAddr, "-max-snapshots-per-atespace=1")
	_, err = dial(limited.addr).CreateSnapshot(t.Context(), &ateenvv1alpha.CreateSnapshotRequest{Id: "snap-2", SourceEnvironmentId: "src"})
	if got := status.Code(err); got != codes.ResourceExhausted {
		t.Fatalf("CreateSnapshot with limit 1: code = %v (%v), want ResourceExhausted", got, err)
	}
}
