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

package apiservice

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gke-labs/env-rl/internal/ate"
	"github.com/gke-labs/env-rl/internal/snapstore"
	ateenvv1alpha "github.com/gke-labs/env-rl/proto/ateenv/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"k8s.io/client-go/kubernetes/fake"
)

// testPrincipalKey is the metadata key whose value the tests' interceptor
// puts in the context as the principal, in place of the Authenticator.
const testPrincipalKey = "test-principal"

func injectPrincipal(ctx context.Context) context.Context {
	md, _ := metadata.FromIncomingContext(ctx)
	if v := md.Get(testPrincipalKey); len(v) > 0 {
		return context.WithValue(ctx, principalKey{}, v[0])
	}
	return ctx
}

// writePolicy writes data to path with a modification time one second
// later than the file's last one, so that each write is a change.
func writePolicy(t *testing.T, path, data string) {
	t.Helper()
	var next time.Time
	if fi, err := os.Stat(path); err == nil {
		next = fi.ModTime().Add(time.Second)
	} else {
		next = time.Now()
	}
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, next, next); err != nil {
		t.Fatal(err)
	}
}

// logRecorder collects the lines of logf.
type logRecorder struct {
	mu    sync.Mutex
	lines []string
}

func (l *logRecorder) logf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

func (l *logRecorder) count(substr string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, s := range l.lines {
		if strings.Contains(s, substr) {
			n++
		}
	}
	return n
}

// newTestAuthorizer writes policy to a new file and returns its Authorizer,
// the file's path and the log of the Authorizer.
func newTestAuthorizer(t *testing.T, policy string) (*Authorizer, string, *logRecorder) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "policy.yaml")
	writePolicy(t, path, policy)
	logs := &logRecorder{}
	a, err := NewAuthorizer(path, logs.logf)
	if err != nil {
		t.Fatal(err)
	}
	return a, path, logs
}

// callUnary runs the unary interceptor of a for method with principal and
// req, and reports the error and whether the handler ran.
func callUnary(a *Authorizer, principal, method string, req any, md ...string) (error, bool) {
	ctx := context.WithValue(context.Background(), principalKey{}, principal)
	if len(md) > 0 {
		ctx = metadata.NewIncomingContext(ctx, metadata.Pairs(md...))
	}
	ran := false
	_, err := a.UnaryInterceptor()(ctx, req, &grpc.UnaryServerInfo{FullMethod: method}, func(context.Context, any) (any, error) {
		ran = true
		return nil, nil
	})
	return err, ran
}

// TestCA7PolicyFileValidation checks CA-7: the plan's example parses, and
// each invalid form is an error, which ends the process at start.
func TestCA7PolicyFileValidation(t *testing.T) {
	valid := []string{
		`bindings:
  - members:
      - oidc:cluster:system:serviceaccount:team-a:trainer
      - mtls:spiffe://cluster.local/ns/team-a/sa/trainer
    atespaces: [team-a]
  - members: [token:static]
    atespaces: [ate-env, team-a, team-b]
`,
		`{"bindings":[{"members":["anonymous","oidc:c:team-a:*","mtls:spiffe://td/ns/a/*"],"atespaces":["*"]}]}`,
	}
	for _, v := range valid {
		if _, err := parseAuthzPolicy([]byte(v)); err != nil {
			t.Errorf("parseAuthzPolicy(%q) = %v, want nil", v, err)
		}
	}
	invalid := map[string]string{
		"unknown top-level field":  "bindings: [{members: [token:static], atespaces: [a]}]\nextra: 1\n",
		"unknown binding field":    "bindings: [{members: [token:static], atespaces: [a], role: viewer}]\n",
		"no bindings":              "bindings: []\n",
		"empty file":               "",
		"empty members":            "bindings: [{members: [], atespaces: [a]}]\n",
		"no members":               "bindings: [{atespaces: [a]}]\n",
		"empty atespaces":          "bindings: [{members: [token:static], atespaces: []}]\n",
		"unknown prefix":           "bindings: [{members: [user:other], atespaces: [a]}]\n",
		"bare name":                "bindings: [{members: [trainer], atespaces: [a]}]\n",
		"empty mtls body":          "bindings: [{members: ['mtls:'], atespaces: [a]}]\n",
		"empty oidc body":          "bindings: [{members: ['oidc:'], atespaces: [a]}]\n",
		"star inside":              "bindings: [{members: ['mtls:a*b'], atespaces: [a]}]\n",
		"star after a letter":      "bindings: [{members: ['oidc:team-a*'], atespaces: [a]}]\n",
		"star alone":               "bindings: [{members: ['oidc:*'], atespaces: [a]}]\n",
		"two stars":                "bindings: [{members: ['oidc:c:*:*'], atespaces: [a]}]\n",
		"star on token":            "bindings: [{members: ['token:*'], atespaces: [a]}]\n",
		"mtls without spiffe":      "bindings: [{members: ['mtls:foo'], atespaces: [a]}]\n",
		"mtls separator only":      "bindings: [{members: ['mtls:/*'], atespaces: [a]}]\n",
		"mtls empty trust domain":  "bindings: [{members: ['mtls:spiffe:///*'], atespaces: [a]}]\n",
		"oidc separator only":      "bindings: [{members: ['oidc::*'], atespaces: [a]}]\n",
		"oidc missing sub":         "bindings: [{members: ['oidc:c'], atespaces: [a]}]\n",
		"case-wrong top field":     "Bindings: [{members: [token:static], atespaces: [a]}]\n",
		"case-wrong binding field": "bindings: [{MEMBERS: [token:static], atespaces: [a]}]\n",
		"second YAML document":     "bindings: [{members: [token:static], atespaces: [a]}]\n---\nbindings: []\n",
		"atespace not a DNS label": "bindings: [{members: [token:static], atespaces: [Team_A]}]\n",
		"atespace pattern":         "bindings: [{members: [token:static], atespaces: ['team-*']}]\n",
		"not YAML":                 "bindings: [\n",
	}
	// CA-81: members that name every trust domain, or no principal.
	ca81Invalid := map[string]string{
		"mtls star after scheme":   "bindings: [{members: ['mtls:spiffe://*'], atespaces: [a]}]\n",
		"mtls no path":             "bindings: [{members: ['mtls:spiffe://td'], atespaces: [a]}]\n",
		"mtls upper trust domain":  "bindings: [{members: ['mtls:spiffe://TD/a'], atespaces: [a]}]\n",
		"mtls star after colon":    "bindings: [{members: ['mtls:spiffe://td:*'], atespaces: [a]}]\n",
		"mtls dot-dot segment":     "bindings: [{members: ['mtls:spiffe://td/../*'], atespaces: [a]}]\n",
		"oidc bad provider name":   "bindings: [{members: ['oidc:a b:x'], atespaces: [a]}]\n",
		"oidc control byte in sub": "bindings: [{members: [\"oidc:c:a\\tb\"], atespaces: [a]}]\n",
		"oidc DEL in sub":          "bindings: [{members: [\"oidc:c:a\\x7fb\"], atespaces: [a]}]\n",
	}
	for name, v := range ca81Invalid {
		invalid[name] = v
	}
	for name, v := range invalid {
		if _, err := parseAuthzPolicy([]byte(v)); err == nil {
			t.Errorf("%s: parseAuthzPolicy(%q) = nil, want an error", name, v)
		}
	}
	if _, err := parseAuthzPolicy([]byte("---\nbindings: [{members: [token:static], atespaces: [a]}]\n")); err != nil {
		t.Errorf("leading --- in single document = %v, want nil", err)
	}
	if _, err := NewAuthorizer(filepath.Join(t.TempDir(), "missing.yaml"), t.Logf); err == nil {
		t.Error("NewAuthorizer of a missing file = nil error")
	}
	okPath := filepath.Join(t.TempDir(), "ok.yaml")
	writePolicy(t, okPath, "bindings: [{members: [token:static], atespaces: [a]}]\n")
	nilLogAuthz, err := NewAuthorizer(okPath, nil)
	if err != nil {
		t.Fatalf("NewAuthorizer with nil logf: %v", err)
	}
	nilLogAuthz.logDenial(PrincipalAnonymous, "m", "a")
	path := filepath.Join(t.TempDir(), "bad.yaml")
	writePolicy(t, path, invalid["star alone"])
	if _, err := NewAuthorizer(path, t.Logf); err == nil {
		t.Error("NewAuthorizer of an invalid file = nil error")
	}
	for name, v := range ca81Invalid {
		writePolicy(t, path, v)
		if _, err := NewAuthorizer(path, t.Logf); err == nil {
			t.Errorf("%s: NewAuthorizer = nil error", name)
		}
	}
}

// TestCA7PrefixMemberMatch checks CA-7: a member that ends in "*" matches
// the principals that start with the rest, and other members match exactly.
func TestCA7PrefixMemberMatch(t *testing.T) {
	p, err := parseAuthzPolicy([]byte(`bindings:
  - members: ["oidc:c:team-a:*", "mtls:spiffe://td/ns/a/*", "token:static"]
    atespaces: [team-a]
  - members: ["oidc:d:team-a:*", anonymous]
    atespaces: [team-a]
`))
	if err != nil {
		t.Fatal(err)
	}
	for principal, want := range map[string]bool{
		"oidc:c:team-a:x":                true,
		"oidc:c:team-a:x:y":              true,
		"oidc:c:team-admin":              false,
		"oidc:c:team-a":                  false,
		"oidc:d:team-a:x":                true,
		"mtls:spiffe://td/ns/a/sa/train": true,
		"mtls:spiffe://td/ns/ab/sa/x":    false,
		"mtls:spiffe://td/ns/a":          false,
		"token:static":                   true,
		"token:staticx":                  false,
		"anonymous":                      true,
	} {
		if got := p.allows(principal, "team-a"); got != want {
			t.Errorf("allows(%q, team-a) = %v, want %v", principal, got, want)
		}
		if got := p.names(principal); got != want {
			t.Errorf("names(%q) = %v, want %v", principal, got, want)
		}
		if p.allows(principal, "team-b") {
			t.Errorf("allows(%q, team-b) = true, want false", principal)
		}
	}
}

// TestCA48PolicyTokenMember checks CA-48: token:<name> with a DNS label name
// is a member that matches exactly, and other token: forms end the parse.
func TestCA48PolicyTokenMember(t *testing.T) {
	p, err := parseAuthzPolicy([]byte(`bindings:
  - members: [token:alice]
    atespaces: [team-a]
  - members: [token:bob, token:static]
    atespaces: [team-b]
`))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		principal, atespace string
		want                bool
	}{
		{"token:alice", "team-a", true},
		{"token:alice", "team-b", false},
		{"token:bob", "team-b", true},
		{"token:bob", "team-a", false},
		{"token:static", "team-b", true},
		{"token:static", "team-a", false},
		{"token:alicex", "team-a", false},
		{"token:alic", "team-a", false},
	} {
		if got := p.allows(tc.principal, tc.atespace); got != tc.want {
			t.Errorf("allows(%q, %q) = %v, want %v", tc.principal, tc.atespace, got, tc.want)
		}
	}
	for _, m := range []string{"token:", "token:*", "token:a*", "token:Alice", "token:a.b", "token:a:b", "'token: a'"} {
		v := "bindings: [{members: [" + m + "], atespaces: [a]}]\n"
		if _, err := parseAuthzPolicy([]byte(v)); err == nil {
			t.Errorf("parseAuthzPolicy(%q) = nil, want an error", v)
		}
	}
}

// TestCA8EveryMethodHasAuthzEntry checks CA-8: each method that Register
// serves has an entry in authzRules, and each entry names a served method.
// A new RPC without an entry fails this test.
func TestCA8EveryMethodHasAuthzEntry(t *testing.T) {
	gs := grpc.NewServer()
	(&Server{}).Register(gs)
	served := map[string]bool{}
	for svc, info := range gs.GetServiceInfo() {
		for _, m := range info.Methods {
			name := "/" + svc + "/" + m.Name
			served[name] = true
			if _, ok := authzRules[name]; !ok {
				t.Errorf("method %s has no entry in authzRules", name)
			}
		}
	}
	if len(served) == 0 {
		t.Fatal("Register served no methods")
	}
	for name := range authzRules {
		if !served[name] {
			t.Errorf("authzRules has an entry for %s, which Register does not serve", name)
		}
	}
}

// TestCA8MethodWithoutEntryDenied checks CA-8: a method without an entry
// is denied, unary or streaming, and its handler does not run.
func TestCA8MethodWithoutEntryDenied(t *testing.T) {
	a, _, _ := newTestAuthorizer(t, "bindings: [{members: [token:static], atespaces: ['*']}]\n")
	const method = "/ateenv.v1alpha.EnvironmentService/NewMethod"
	err, ran := callUnary(a, PrincipalStaticToken, method, &ateenvv1alpha.GetEnvironmentRequest{})
	if status.Code(err) != codes.PermissionDenied || ran {
		t.Errorf("unary: err = %v, handler ran = %v; want PermissionDenied and no handler", err, ran)
	}
	ctx := context.WithValue(context.Background(), principalKey{}, PrincipalStaticToken)
	ran = false
	err = a.StreamInterceptor()(nil, &fakeServerStream{ctx: ctx}, &grpc.StreamServerInfo{FullMethod: method}, func(any, grpc.ServerStream) error {
		ran = true
		return nil
	})
	if status.Code(err) != codes.PermissionDenied || ran {
		t.Errorf("stream: err = %v, handler ran = %v; want PermissionDenied and no handler", err, ran)
	}
}

type fakeServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *fakeServerStream) Context() context.Context { return s.ctx }

// countingListener accepts and closes connections and counts them.
func countingListener(t *testing.T) (string, *atomic.Int32) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { lis.Close() })
	var n atomic.Int32
	go func() {
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			n.Add(1)
			c.Close()
		}
	}()
	return lis.Addr().String(), &n
}

// authzServer is a Server with a, behind the test principal interceptor and
// a's interceptors, whose control plane and router are listeners that count
// connections.
type authzServer struct {
	srv             *Server
	conn            *grpc.ClientConn
	control, router *atomic.Int32
}

func newAuthzServer(t *testing.T, a *Authorizer) *authzServer {
	t.Helper()
	controlAddr, control := countingListener(t)
	routerAddr, router := countingListener(t)
	srv, conn, _ := serveAuthz(t, a, controlAddr, routerAddr)
	return &authzServer{srv: srv, conn: conn, control: control, router: router}
}

// cleanupTB is a testing.T or a rapid.T.
type cleanupTB interface {
	Helper()
	Fatal(args ...any)
	Cleanup(func())
}

// serveAuthz serves a Server on the control plane and the router at the
// given addresses, behind the test principal interceptor and a's
// interceptors, and returns it, a client connection to it and the count of
// calls that a's interceptors passed to the handler: each unary call, and
// each stream whose handler received its first message. tb's cleanup stops
// them.
func serveAuthz(tb cleanupTB, a *Authorizer, controlAddr, routerAddr string) (*Server, *grpc.ClientConn, *atomic.Int64) {
	tb.Helper()
	client, err := ate.New(ate.Options{ControlAddr: controlAddr, RouterAddr: routerAddr, SkipVerify: true})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { client.Close() })
	srv := New(client, routerAddr, "")
	srv.WakeBudget = 200 * time.Millisecond
	srv.WakeRunningBudget = 200 * time.Millisecond
	tb.Cleanup(srv.Close)
	var handled atomic.Int64
	gs := grpc.NewServer(
		grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
			return h(injectPrincipal(ctx), req)
		}, a.UnaryInterceptor(), func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
			handled.Add(1)
			return h(ctx, req)
		}),
		grpc.ChainStreamInterceptor(func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, h grpc.StreamHandler) error {
			return h(srv, &principalStream{ServerStream: ss, ctx: injectPrincipal(ss.Context())})
		}, a.StreamInterceptor(), func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, h grpc.StreamHandler) error {
			return h(srv, &handledStream{ServerStream: ss, handled: &handled})
		}),
	)
	srv.Register(gs)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatal(err)
	}
	go gs.Serve(lis)
	tb.Cleanup(gs.Stop)
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { conn.Close() })
	return srv, conn, &handled
}

// handledStream counts its stream once, when the handler receives the first
// message. An EnvironmentService stream is authorized on that message.
type handledStream struct {
	grpc.ServerStream
	handled *atomic.Int64
	counted bool
}

func (s *handledStream) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	if !s.counted {
		s.counted = true
		s.handled.Add(1)
	}
	return nil
}

func principalCtx(t *testing.T, principal string, kv ...string) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return metadata.AppendToOutgoingContext(ctx, append([]string{testPrincipalKey, principal}, kv...)...)
}

func (s *authzServer) checkNoCalls(t *testing.T, what string) {
	t.Helper()
	// Give a call that leaked past the check time to dial.
	time.Sleep(50 * time.Millisecond)
	if c, r := s.control.Load(), s.router.Load(); c != 0 || r != 0 {
		t.Errorf("%s: %d control-plane and %d router connection(s), want 0", what, c, r)
	}
}

func wantDenied(t *testing.T, what string, err error, principal, atespace string) {
	t.Helper()
	want := fmt.Sprintf("principal %q may not use atespace %q", principal, atespace)
	if status.Code(err) != codes.PermissionDenied || status.Convert(err).Message() != want {
		t.Errorf("%s: err = %v, want PermissionDenied %q", what, err, want)
	}
}

const teamAPolicy = `bindings:
  - members: ["mtls:spiffe://td/ns/team-a/sa/trainer", "oidc:c:team-a:*"]
    atespaces: [team-a]
`

// TestCA28DeniedBeforeControlPlane checks CA-28: a unary call whose
// principal no binding pairs with its atespace gets PermissionDenied with
// the principal and the atespace, and the server opens no connection to the
// control plane or the router.
func TestCA28DeniedBeforeControlPlane(t *testing.T) {
	a, _, _ := newTestAuthorizer(t, teamAPolicy)
	s := newAuthzServer(t, a)
	env := ateenvv1alpha.NewEnvironmentServiceClient(s.conn)
	const p = "mtls:spiffe://td/ns/team-b/sa/trainer"
	ctx := principalCtx(t, p)
	_, err := env.GetEnvironment(ctx, &ateenvv1alpha.GetEnvironmentRequest{Id: "e1", Atespace: "team-a"})
	wantDenied(t, "GetEnvironment", err, p, "team-a")
	_, err = env.DeleteEnvironment(ctx, &ateenvv1alpha.DeleteEnvironmentRequest{Id: "e1"})
	wantDenied(t, "DeleteEnvironment", err, p, "ate-env")
	_, err = env.CreateEnvironment(principalCtx(t, "oidc:c:team-a:x"), &ateenvv1alpha.CreateEnvironmentRequest{Atespace: "team-b"})
	wantDenied(t, "CreateEnvironment", err, "oidc:c:team-a:x", "team-b")
	s.checkNoCalls(t, "denied unary calls")
}

// TestCA28DeniedStreamingBeforeCall checks CA-28 for a server-streaming
// EnvironmentService method: WarmImage is denied on its request message,
// before the handler makes a call.
func TestCA28DeniedStreamingBeforeCall(t *testing.T) {
	a, _, _ := newTestAuthorizer(t, teamAPolicy)
	s := newAuthzServer(t, a)
	const p = "oidc:c:team-b:x"
	stream, err := ateenvv1alpha.NewEnvironmentServiceClient(s.conn).WarmImage(principalCtx(t, p), &ateenvv1alpha.WarmImageRequest{
		Template: &ateenvv1alpha.Template{Atespace: "team-a"}, RootfsImage: "example.com/img@sha256:" + strings.Repeat("a", 64),
	})
	if err == nil {
		_, err = stream.Recv()
	}
	wantDenied(t, "WarmImage", err, p, "team-a")
	s.checkNoCalls(t, "denied WarmImage")
}

// TestCA28DeniedGuestCall checks CA-28 for guest methods, unary,
// server-streaming and client-streaming: the atespace of x-env-atespace is
// checked before the handler starts, and nothing is dialed.
func TestCA28DeniedGuestCall(t *testing.T) {
	a, _, _ := newTestAuthorizer(t, teamAPolicy)
	s := newAuthzServer(t, a)
	const p = "oidc:c:team-a:x"
	ctx := principalCtx(t, p, "x-env-id", "e1", "x-env-atespace", "team-b")
	proc := ateenvv1alpha.NewProcessServiceClient(s.conn)
	_, err := proc.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{})
	wantDenied(t, "StartProcess", err, p, "team-b")
	out, err := proc.StreamProcessOutput(ctx, &ateenvv1alpha.StreamProcessOutputRequest{})
	if err == nil {
		_, err = out.Recv()
	}
	wantDenied(t, "StreamProcessOutput", err, p, "team-b")
	in, err := proc.WriteProcessInput(ctx)
	if err == nil {
		_, err = in.CloseAndRecv()
	}
	wantDenied(t, "WriteProcessInput", err, p, "team-b")
	read, err := ateenvv1alpha.NewFileSystemServiceClient(s.conn).ReadFile(principalCtx(t, p, "x-env-id", "e1"), &ateenvv1alpha.ReadFileRequest{Path: "/x"})
	if err == nil {
		_, err = read.Recv()
	}
	wantDenied(t, "ReadFile", err, p, "ate-env")
	s.checkNoCalls(t, "denied guest calls")
}

// TestCA28AllowedPrincipal checks CA-28: a bound principal's call reaches
// the handler, which then calls the control plane.
func TestCA28AllowedPrincipal(t *testing.T) {
	a, _, _ := newTestAuthorizer(t, teamAPolicy)
	s := newAuthzServer(t, a)
	ctx, cancel := context.WithTimeout(principalCtx(t, "mtls:spiffe://td/ns/team-a/sa/trainer"), time.Second)
	defer cancel()
	_, err := ateenvv1alpha.NewEnvironmentServiceClient(s.conn).GetEnvironment(ctx, &ateenvv1alpha.GetEnvironmentRequest{Id: "e1", Atespace: "team-a"})
	if status.Code(err) == codes.PermissionDenied {
		t.Fatalf("GetEnvironment of a bound principal: %v", err)
	}
	if s.control.Load() == 0 {
		t.Errorf("the handler of an allowed call made no control-plane connection (err %v)", err)
	}
}

// TestCA29CreateUsesTemplateDefaults checks CA-29: CreateEnvironment is
// checked on templateDefaults: the request's atespace, else the template's,
// else ate-env.
func TestCA29CreateUsesTemplateDefaults(t *testing.T) {
	a, _, _ := newTestAuthorizer(t, "bindings: [{members: [token:static], atespaces: [team-a]}]\n")
	const create = ateenvv1alpha.EnvironmentService_CreateEnvironment_FullMethodName
	for _, tc := range []struct {
		req  *ateenvv1alpha.CreateEnvironmentRequest
		want string // the atespace checked
	}{
		{&ateenvv1alpha.CreateEnvironmentRequest{Template: &ateenvv1alpha.Template{Atespace: "team-a"}}, "team-a"},
		{&ateenvv1alpha.CreateEnvironmentRequest{Atespace: "team-a", Template: &ateenvv1alpha.Template{Atespace: "team-b"}}, "team-a"},
		{&ateenvv1alpha.CreateEnvironmentRequest{Atespace: "team-b", Template: &ateenvv1alpha.Template{Atespace: "team-a"}}, "team-b"},
		{&ateenvv1alpha.CreateEnvironmentRequest{}, "ate-env"},
	} {
		err, ran := callUnary(a, PrincipalStaticToken, create, tc.req)
		if tc.want == "team-a" {
			if err != nil || !ran {
				t.Errorf("Create %v: err = %v, ran = %v; want the handler", tc.req, err, ran)
			}
			continue
		}
		wantDenied(t, fmt.Sprintf("Create %v", tc.req), err, PrincipalStaticToken, tc.want)
	}
}

// TestCA29AtespaceResolvers checks CA-29 for each method: the atespace
// checked is the one its handler acts in.
func TestCA29AtespaceResolvers(t *testing.T) {
	a, _, _ := newTestAuthorizer(t, "bindings: [{members: [token:static], atespaces: [team-a]}]\n")
	tmpl := func(space string) *ateenvv1alpha.Template { return &ateenvv1alpha.Template{Atespace: space} }
	type reqFor func(space string) any
	byRequest := map[string]reqFor{
		ateenvv1alpha.EnvironmentService_GetEnvironment_FullMethodName: func(s string) any { return &ateenvv1alpha.GetEnvironmentRequest{Atespace: s} },
		ateenvv1alpha.EnvironmentService_ListEnvironments_FullMethodName: func(s string) any {
			return &ateenvv1alpha.ListEnvironmentsRequest{Atespace: s}
		},
		ateenvv1alpha.EnvironmentService_SuspendEnvironment_FullMethodName: func(s string) any {
			return &ateenvv1alpha.SuspendEnvironmentRequest{Atespace: s}
		},
		ateenvv1alpha.EnvironmentService_DeleteEnvironment_FullMethodName: func(s string) any {
			return &ateenvv1alpha.DeleteEnvironmentRequest{Atespace: s}
		},
		ateenvv1alpha.EnvironmentService_SetEnvironmentTimeToLive_FullMethodName: func(s string) any {
			return &ateenvv1alpha.SetEnvironmentTimeToLiveRequest{Atespace: s}
		},
		ateenvv1alpha.EnvironmentService_ForkEnvironment_FullMethodName: func(s string) any {
			return &ateenvv1alpha.ForkEnvironmentRequest{Atespace: s}
		},
		ateenvv1alpha.EnvironmentService_CreateSnapshot_FullMethodName: func(s string) any {
			return &ateenvv1alpha.CreateSnapshotRequest{Atespace: s}
		},
		ateenvv1alpha.EnvironmentService_GetSnapshot_FullMethodName: func(s string) any {
			return &ateenvv1alpha.GetSnapshotRequest{Atespace: s}
		},
		ateenvv1alpha.EnvironmentService_ListSnapshots_FullMethodName: func(s string) any {
			return &ateenvv1alpha.ListSnapshotsRequest{Atespace: s}
		},
		ateenvv1alpha.EnvironmentService_DeleteSnapshot_FullMethodName: func(s string) any {
			return &ateenvv1alpha.DeleteSnapshotRequest{Atespace: s}
		},
		ateenvv1alpha.EnvironmentService_SetSnapshotTimeToLive_FullMethodName: func(s string) any {
			return &ateenvv1alpha.SetSnapshotTimeToLiveRequest{Atespace: s}
		},
		ateenvv1alpha.EnvironmentService_SetEnvironmentEgressPolicy_FullMethodName: func(s string) any {
			return &ateenvv1alpha.SetEnvironmentEgressPolicyRequest{Atespace: s}
		},
		ateenvv1alpha.EnvironmentService_GetEnvironmentEgressPolicy_FullMethodName: func(s string) any {
			return &ateenvv1alpha.GetEnvironmentEgressPolicyRequest{Atespace: s}
		},
		ateenvv1alpha.EnvironmentService_CheckEnvironmentEgress_FullMethodName: func(s string) any {
			return &ateenvv1alpha.CheckEnvironmentEgressRequest{Atespace: s}
		},
		ateenvv1alpha.EnvironmentService_ProbeEnvironment_FullMethodName: func(s string) any {
			return &ateenvv1alpha.ProbeEnvironmentRequest{Atespace: s}
		},
	}
	byTemplate := map[string]reqFor{
		ateenvv1alpha.EnvironmentService_CreateEnvironment_FullMethodName: func(s string) any {
			return &ateenvv1alpha.CreateEnvironmentRequest{Template: tmpl(s)}
		},
		ateenvv1alpha.EnvironmentService_GetImageStatus_FullMethodName: func(s string) any {
			return &ateenvv1alpha.GetImageStatusRequest{Template: tmpl(s)}
		},
		ateenvv1alpha.EnvironmentService_EnsureImageTemplate_FullMethodName: func(s string) any {
			return &ateenvv1alpha.EnsureImageTemplateRequest{Template: tmpl(s)}
		},
		ateenvv1alpha.EnvironmentService_ListPlacementDomains_FullMethodName: func(s string) any {
			return &ateenvv1alpha.ListPlacementDomainsRequest{Template: tmpl(s)}
		},
		ateenvv1alpha.EnvironmentService_CheckImagePull_FullMethodName: func(s string) any {
			return &ateenvv1alpha.CheckImagePullRequest{Template: tmpl(s)}
		},
	}
	check := func(method string, mk reqFor) {
		t.Helper()
		if err, ran := callUnary(a, PrincipalStaticToken, method, mk("team-a")); err != nil || !ran {
			t.Errorf("%s in team-a: err = %v, ran = %v; want the handler", method, err, ran)
		}
		err, _ := callUnary(a, PrincipalStaticToken, method, mk("team-b"))
		wantDenied(t, method+" in team-b", err, PrincipalStaticToken, "team-b")
		err, _ = callUnary(a, PrincipalStaticToken, method, mk(""))
		wantDenied(t, method+" with no atespace", err, PrincipalStaticToken, "ate-env")
	}
	for m, mk := range byRequest {
		check(m, mk)
	}
	for m, mk := range byTemplate {
		check(m, mk)
	}
	// The request's atespace wins over the template's.
	for m, req := range map[string]any{
		ateenvv1alpha.EnvironmentService_GetImageStatus_FullMethodName:       &ateenvv1alpha.GetImageStatusRequest{Atespace: "team-b", Template: tmpl("team-a")},
		ateenvv1alpha.EnvironmentService_EnsureImageTemplate_FullMethodName:  &ateenvv1alpha.EnsureImageTemplateRequest{Atespace: "team-b", Template: tmpl("team-a")},
		ateenvv1alpha.EnvironmentService_ListPlacementDomains_FullMethodName: &ateenvv1alpha.ListPlacementDomainsRequest{Atespace: "team-b", Template: tmpl("team-a")},
		ateenvv1alpha.EnvironmentService_CheckImagePull_FullMethodName:       &ateenvv1alpha.CheckImagePullRequest{Atespace: "team-b", Template: tmpl("team-a")},
	} {
		err, _ := callUnary(a, PrincipalStaticToken, m, req)
		wantDenied(t, m+" with atespace team-b and a team-a template", err, PrincipalStaticToken, "team-b")
	}
	// WarmImage, on the first message of its stream.
	warm := func(space string) error {
		ctx := context.WithValue(context.Background(), principalKey{}, PrincipalStaticToken)
		ss := &recvStream{fakeServerStream: fakeServerStream{ctx: ctx}, msg: &ateenvv1alpha.WarmImageRequest{Template: tmpl(space)}}
		return a.StreamInterceptor()(nil, ss, &grpc.StreamServerInfo{FullMethod: ateenvv1alpha.EnvironmentService_WarmImage_FullMethodName}, func(_ any, s grpc.ServerStream) error {
			return s.RecvMsg(&ateenvv1alpha.WarmImageRequest{})
		})
	}
	if err := warm("team-a"); err != nil {
		t.Errorf("WarmImage in team-a: %v", err)
	}
	wantDenied(t, "WarmImage in team-b", warm("team-b"), PrincipalStaticToken, "team-b")
	// Guest methods, on x-env-atespace.
	for name, rule := range authzRules {
		if !rule.guest {
			continue
		}
		if err, ran := callUnary(a, PrincipalStaticToken, name, nil, "x-env-id", "e1", "x-env-atespace", "team-a"); err != nil || !ran {
			t.Errorf("%s in team-a: err = %v, ran = %v", name, err, ran)
		}
		err, _ := callUnary(a, PrincipalStaticToken, name, nil, "x-env-id", "e1", "x-env-atespace", "team-b")
		wantDenied(t, name+" in team-b", err, PrincipalStaticToken, "team-b")
		err, _ = callUnary(a, PrincipalStaticToken, name, nil, "x-env-id", "e1")
		wantDenied(t, name+" with no atespace", err, PrincipalStaticToken, "ate-env")
	}
}

// recvStream answers RecvMsg with msg.
type recvStream struct {
	fakeServerStream
	msg *ateenvv1alpha.WarmImageRequest
}

func (s *recvStream) RecvMsg(m any) error {
	proto.Merge(m.(proto.Message), s.msg)
	return nil
}

// TestCA30UnboundPrincipalDeniedServerInfo checks CA-30: GetServerInfo,
// and ListPlacementDomains without a template or atespace, need a principal
// that one binding names, in any atespace.
func TestCA30UnboundPrincipalDeniedServerInfo(t *testing.T) {
	a, _, _ := newTestAuthorizer(t, teamAPolicy)
	const bound, unbound = "oidc:c:team-a:x", "oidc:c:team-b:x"
	info := ateenvv1alpha.EnvironmentService_GetServerInfo_FullMethodName
	placement := ateenvv1alpha.EnvironmentService_ListPlacementDomains_FullMethodName
	for _, tc := range []struct {
		method string
		req    any
	}{
		{info, &ateenvv1alpha.GetServerInfoRequest{}},
		{placement, &ateenvv1alpha.ListPlacementDomainsRequest{}},
	} {
		if err, ran := callUnary(a, bound, tc.method, tc.req); err != nil || !ran {
			t.Errorf("%s of a bound principal: err = %v, ran = %v", tc.method, err, ran)
		}
		err, ran := callUnary(a, unbound, tc.method, tc.req)
		if status.Code(err) != codes.PermissionDenied || ran || !strings.Contains(err.Error(), unbound) {
			t.Errorf("%s of an unbound principal: err = %v, ran = %v; want PermissionDenied naming it", tc.method, err, ran)
		}
	}
	err, _ := callUnary(a, bound, placement, &ateenvv1alpha.ListPlacementDomainsRequest{Atespace: "team-b"})
	wantDenied(t, "ListPlacementDomains in team-b", err, bound, "team-b")
}

// TestCA31RejectsNonDNSLabel checks CA-31: an atespace, or the environment
// id of a guest call, that is not a DNS label gets InvalidArgument before
// the policy lookup, also for a principal that no binding names.
func TestCA31RejectsNonDNSLabel(t *testing.T) {
	a, _, _ := newTestAuthorizer(t, "bindings: [{members: [token:static], atespaces: ['*']}]\n")
	for _, principal := range []string{PrincipalStaticToken, "oidc:c:nobody"} {
		for name, tc := range map[string]struct {
			method string
			req    any
			md     []string
		}{
			"request atespace":  {ateenvv1alpha.EnvironmentService_GetEnvironment_FullMethodName, &ateenvv1alpha.GetEnvironmentRequest{Atespace: "Team_A"}, nil},
			"template atespace": {ateenvv1alpha.EnvironmentService_CreateEnvironment_FullMethodName, &ateenvv1alpha.CreateEnvironmentRequest{Template: &ateenvv1alpha.Template{Atespace: "a/b"}}, nil},
			"placement":         {ateenvv1alpha.EnvironmentService_ListPlacementDomains_FullMethodName, &ateenvv1alpha.ListPlacementDomainsRequest{Atespace: "a.b"}, nil},
			"guest id":          {ateenvv1alpha.ProcessService_StartProcess_FullMethodName, nil, []string{"x-env-id", "a/b"}},
			"guest id escaped":  {ateenvv1alpha.FileSystemService_ReadFile_FullMethodName, nil, []string{"x-env-id", "a%2Fb"}},
			"guest atespace":    {ateenvv1alpha.ProcessService_GetProcess_FullMethodName, nil, []string{"x-env-id", "e1", "x-env-atespace", "-bad"}},
		} {
			err, ran := callUnary(a, principal, tc.method, tc.req, tc.md...)
			if status.Code(err) != codes.InvalidArgument || ran {
				t.Errorf("%s, %s: err = %v, ran = %v; want InvalidArgument", principal, name, err, ran)
			}
		}
	}
}

// TestCA20PolicyReload checks CA-20: a valid change to the file applies to
// the next request with no restart.
func TestCA20PolicyReload(t *testing.T) {
	a, path, _ := newTestAuthorizer(t, "bindings: [{members: [token:static], atespaces: [team-a]}]\n")
	get := ateenvv1alpha.EnvironmentService_GetEnvironment_FullMethodName
	if err, _ := callUnary(a, PrincipalStaticToken, get, &ateenvv1alpha.GetEnvironmentRequest{Atespace: "team-a"}); err != nil {
		t.Fatalf("before the change: %v", err)
	}
	writePolicy(t, path, "bindings: [{members: [token:static], atespaces: [team-b]}]\n")
	err, _ := callUnary(a, PrincipalStaticToken, get, &ateenvv1alpha.GetEnvironmentRequest{Atespace: "team-a"})
	wantDenied(t, "team-a after the change", err, PrincipalStaticToken, "team-a")
	if err, _ := callUnary(a, PrincipalStaticToken, get, &ateenvv1alpha.GetEnvironmentRequest{Atespace: "team-b"}); err != nil {
		t.Errorf("team-b after the change: %v", err)
	}
	// A rewrite of another size applies without a new modification time.
	if err := os.WriteFile(path, []byte("bindings: [{members: [token:static], atespaces: [team-ab]}]\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err, _ := callUnary(a, PrincipalStaticToken, get, &ateenvv1alpha.GetEnvironmentRequest{Atespace: "team-ab"}); err != nil {
		t.Errorf("team-ab after a rewrite of another size: %v", err)
	}
	// A ConfigMap update swaps a symlink to a new file.
	dir := filepath.Dir(path)
	next := filepath.Join(dir, "next.yaml")
	writePolicy(t, next, "bindings: [{members: [token:static], atespaces: [team-c]}]\n")
	if err := os.Rename(next, path); err != nil {
		t.Fatal(err)
	}
	if err, _ := callUnary(a, PrincipalStaticToken, get, &ateenvv1alpha.GetEnvironmentRequest{Atespace: "team-c"}); err != nil {
		t.Errorf("team-c after a new file: %v", err)
	}
}

// TestCA20InvalidReloadKeepsPolicy checks CA-20: a change that fails to
// validate or to read keeps the last valid policy.
func TestCA20InvalidReloadKeepsPolicy(t *testing.T) {
	a, path, _ := newTestAuthorizer(t, "bindings: [{members: [token:static], atespaces: [team-a]}]\n")
	get := ateenvv1alpha.EnvironmentService_GetEnvironment_FullMethodName
	allowed := func(what string) {
		t.Helper()
		if err, _ := callUnary(a, PrincipalStaticToken, get, &ateenvv1alpha.GetEnvironmentRequest{Atespace: "team-a"}); err != nil {
			t.Errorf("%s: %v, want the last valid policy", what, err)
		}
	}
	writePolicy(t, path, "bindings: []\n")
	allowed("after an invalid change")
	writePolicy(t, path, "bindings: [\n")
	allowed("after a change that does not parse")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	allowed("after the file is removed")
	writePolicy(t, path, "bindings: [{members: [token:static], atespaces: [team-b]}]\n")
	err, _ := callUnary(a, PrincipalStaticToken, get, &ateenvv1alpha.GetEnvironmentRequest{Atespace: "team-a"})
	wantDenied(t, "after a valid change", err, PrincipalStaticToken, "team-a")
}

// TestCA40InvalidReloadLogsOncePerChange checks CA-40: a change that fails
// to read or validate is logged once, also when later requests read the
// same file, and the next failing change is logged again.
func TestCA40InvalidReloadLogsOncePerChange(t *testing.T) {
	a, path, logs := newTestAuthorizer(t, "bindings: [{members: [token:static], atespaces: [team-a]}]\n")
	get := ateenvv1alpha.EnvironmentService_GetEnvironment_FullMethodName
	calls := func() {
		for range 3 {
			callUnary(a, PrincipalStaticToken, get, &ateenvv1alpha.GetEnvironmentRequest{Atespace: "team-a"})
		}
	}
	const reload = "keeping the last valid policy"
	writePolicy(t, path, "bindings: []\n")
	calls()
	if n := logs.count(reload); n != 1 {
		t.Errorf("after one invalid change: %d log lines, want 1", n)
	}
	writePolicy(t, path, "bindings: [{members: ['oidc:*'], atespaces: [a]}]\n")
	calls()
	if n := logs.count(reload); n != 2 {
		t.Errorf("after a second invalid change: %d log lines, want 2", n)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	calls()
	if n := logs.count(reload); n != 3 {
		t.Errorf("after the file is removed: %d log lines, want 3", n)
	}
	// Concurrent requests during one failing change log it once.
	writePolicy(t, path, "bindings: [{members: [token:static], atespaces: [team-a]}]\n")
	calls()
	writePolicy(t, path, "bindings: [{members: [], atespaces: [a]}]\n")
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			calls()
		}()
	}
	wg.Wait()
	if n := logs.count(reload); n != 4 {
		t.Errorf("after a change read by concurrent requests: %d log lines, want 4", n)
	}
	// Restoring the exact same file stat (e.g. symlink swap back) clears the
	// remembered open error, so a second removal logs again.
	writePolicy(t, path, "bindings: [{members: [token:static], atespaces: [team-a]}]\n")
	calls()
	saved := filepath.Join(filepath.Dir(path), "saved.yaml")
	if err := os.Link(path, saved); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	calls()
	if n := logs.count(reload); n != 5 {
		t.Errorf("after first removal: %d log lines, want 5", n)
	}
	if err := os.Link(saved, path); err != nil {
		t.Fatal(err)
	}
	calls()
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	calls()
	if n := logs.count(reload); n != 6 {
		t.Errorf("after removal, same-stat restore, and second removal: %d log lines, want 6", n)
	}
}

// TestDenialLogBounded checks that the denial log keeps at most
// maxDenialKeys keys and logs each principal and atespace at most once per
// second.
func TestDenialLogBounded(t *testing.T) {
	a, _, logs := newTestAuthorizer(t, teamAPolicy)
	for i := range 3 * maxDenialKeys {
		a.logDenial("oidc:c:x", "m", fmt.Sprintf("a%d", i))
		a.logDenial("oidc:c:x", "m", fmt.Sprintf("a%d", i))
	}
	if n := len(a.denials); n > maxDenialKeys {
		t.Errorf("%d keys, want at most %d", n, maxDenialKeys)
	}
	if n := logs.count("denied"); n > maxDenialKeys {
		t.Errorf("%d denial lines in one second, want at most %d", n, maxDenialKeys)
	}
}

// streamStub serves StreamProcessOutput, ReadFile and WarmImage: each sends
// one message, waits for release, and sends one more.
type streamStub struct {
	ateenvv1alpha.UnimplementedProcessServiceServer
	ateenvv1alpha.UnimplementedFileSystemServiceServer
	ateenvv1alpha.UnimplementedEnvironmentServiceServer
	release chan struct{}
}

func (s *streamStub) StreamProcessOutput(_ *ateenvv1alpha.StreamProcessOutputRequest, stream grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error {
	for i := range 2 {
		if i == 1 {
			<-s.release
		}
		if err := stream.Send(&ateenvv1alpha.ProcessOutput{}); err != nil {
			return err
		}
	}
	return nil
}

func (s *streamStub) ReadFile(_ *ateenvv1alpha.ReadFileRequest, stream grpc.ServerStreamingServer[ateenvv1alpha.ReadFileResponse]) error {
	for i := range 2 {
		if i == 1 {
			<-s.release
		}
		if err := stream.Send(&ateenvv1alpha.ReadFileResponse{}); err != nil {
			return err
		}
	}
	return nil
}

func (s *streamStub) WarmImage(_ *ateenvv1alpha.WarmImageRequest, stream grpc.ServerStreamingServer[ateenvv1alpha.WarmImageEvent]) error {
	for i := range 2 {
		if i == 1 {
			<-s.release
		}
		if err := stream.Send(&ateenvv1alpha.WarmImageEvent{}); err != nil {
			return err
		}
	}
	return nil
}

// TestCA38OpenStreamOutlivesBindingRemoval checks CA-38: a server-streaming
// call that is open when a change to the file removes its binding continues
// until it ends, and the next call of that principal gets PermissionDenied.
func TestCA38OpenStreamOutlivesBindingRemoval(t *testing.T) {
	const bound = "bindings: [{members: [token:static], atespaces: [team-a]}]\n"
	const removed = "bindings: [{members: [anonymous], atespaces: [team-a]}]\n"
	for _, tc := range []struct {
		name string
		open func(ctx context.Context, conn *grpc.ClientConn) (func() error, error)
	}{
		{"StreamProcessOutput", func(ctx context.Context, conn *grpc.ClientConn) (func() error, error) {
			ctx = metadata.AppendToOutgoingContext(ctx, "x-env-id", "e1", "x-env-atespace", "team-a")
			s, err := ateenvv1alpha.NewProcessServiceClient(conn).StreamProcessOutput(ctx, &ateenvv1alpha.StreamProcessOutputRequest{})
			if err != nil {
				return nil, err
			}
			return func() error { _, err := s.Recv(); return err }, nil
		}},
		{"ReadFile", func(ctx context.Context, conn *grpc.ClientConn) (func() error, error) {
			ctx = metadata.AppendToOutgoingContext(ctx, "x-env-id", "e1", "x-env-atespace", "team-a")
			s, err := ateenvv1alpha.NewFileSystemServiceClient(conn).ReadFile(ctx, &ateenvv1alpha.ReadFileRequest{Path: "/x"})
			if err != nil {
				return nil, err
			}
			return func() error { _, err := s.Recv(); return err }, nil
		}},
		{"WarmImage", func(ctx context.Context, conn *grpc.ClientConn) (func() error, error) {
			s, err := ateenvv1alpha.NewEnvironmentServiceClient(conn).WarmImage(ctx, &ateenvv1alpha.WarmImageRequest{Atespace: "team-a"})
			if err != nil {
				return nil, err
			}
			return func() error { _, err := s.Recv(); return err }, nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, path, _ := newTestAuthorizer(t, bound)
			stub := &streamStub{release: make(chan struct{})}
			gs := grpc.NewServer(
				grpc.ChainStreamInterceptor(func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, h grpc.StreamHandler) error {
					return h(srv, &principalStream{ServerStream: ss, ctx: injectPrincipal(ss.Context())})
				}, a.StreamInterceptor()),
			)
			ateenvv1alpha.RegisterProcessServiceServer(gs, stub)
			ateenvv1alpha.RegisterFileSystemServiceServer(gs, stub)
			ateenvv1alpha.RegisterEnvironmentServiceServer(gs, stub)
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			go gs.Serve(lis)
			t.Cleanup(gs.Stop)
			conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { conn.Close() })

			recv, err := tc.open(principalCtx(t, PrincipalStaticToken), conn)
			if err != nil {
				t.Fatal(err)
			}
			if err := recv(); err != nil {
				t.Fatalf("first message: %v", err)
			}
			writePolicy(t, path, removed)
			// The next call reads the new policy.
			next, err := tc.open(principalCtx(t, PrincipalStaticToken), conn)
			if err == nil {
				err = next()
			}
			wantDenied(t, "the next call", err, PrincipalStaticToken, "team-a")
			close(stub.release)
			if err := recv(); err != nil {
				t.Errorf("second message of the open stream: %v", err)
			}
			if err := recv(); err != io.EOF {
				t.Errorf("end of the open stream: %v, want EOF", err)
			}
		})
	}
}

// TestAuthorizerHTTPPolicyChecks checks Authorizer.WrapMCP (CA-9) and
// Authorizer.AuthorizePortProxy (CA-10) directly: policy matching, default
// atespace, DNS-label rejection before policy lookup, reload (CA-20), denial
// logging, and failing closed when no principal is in context.
func TestAuthorizerHTTPPolicyChecks(t *testing.T) {
	a, path, logs := newTestAuthorizer(t, teamAPolicy)
	var ran bool
	var gotAtespace string
	var hasAtespace bool
	mux := http.NewServeMux()
	mux.Handle("/v1alpha/envs/{id}/mcp", a.WrapMCP(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		ran = true
		gotAtespace, hasAtespace = ate.AtespaceFromContext(r.Context())
	})))

	for principal, allowed := range map[string]bool{
		"mtls:spiffe://td/ns/team-a/sa/trainer": true,
		"oidc:c:team-a:x":                       true,
		"oidc:c:team-b:x":                       false,
		PrincipalStaticToken:                    false,
		PrincipalAnonymous:                      false,
	} {
		ran = false
		gotAtespace, hasAtespace = "", false
		r := httptest.NewRequest(http.MethodPost, "/v1alpha/envs/e1/mcp?atespace=team-a", nil)
		r = r.WithContext(context.WithValue(r.Context(), principalKey{}, principal))
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		wantCode := http.StatusForbidden
		if allowed {
			wantCode = http.StatusOK
		}
		if w.Code != wantCode || ran != allowed {
			t.Errorf("MCP %s on team-a: status %d, handler ran %v; want %d, %v", principal, w.Code, ran, wantCode, allowed)
		}
		if allowed && (!hasAtespace || gotAtespace != "team-a") {
			t.Errorf("MCP %s context atespace = (%q, %v), want (%q, true)", principal, gotAtespace, hasAtespace, "team-a")
		}
		if !allowed {
			want := fmt.Sprintf("principal %q may not use atespace %q", principal, "team-a")
			if strings.TrimSpace(w.Body.String()) != want {
				t.Errorf("MCP %s body = %q, want %q", principal, strings.TrimSpace(w.Body.String()), want)
			}
		}
		err := a.AuthorizePortProxy(principal, "team-a")
		if allowed && err != nil {
			t.Errorf("AuthorizePortProxy(%s, team-a) = %v, want nil", principal, err)
		}
		if !allowed {
			want := fmt.Sprintf("principal %q may not use atespace %q", principal, "team-a")
			if err == nil || err.Error() != want {
				t.Errorf("AuthorizePortProxy(%s, team-a) = %v, want %q", principal, err, want)
			}
		}
	}

	// Default atespace when the query parameter is absent or empty.
	for _, target := range []string{"/v1alpha/envs/e1/mcp", "/v1alpha/envs/e1/mcp?atespace="} {
		ran = false
		r := httptest.NewRequest(http.MethodPost, target, nil)
		r = r.WithContext(context.WithValue(r.Context(), principalKey{}, "oidc:c:team-a:x"))
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		want := fmt.Sprintf("principal %q may not use atespace %q", "oidc:c:team-a:x", DefaultAtespace)
		if w.Code != http.StatusForbidden || ran || strings.TrimSpace(w.Body.String()) != want {
			t.Errorf("MCP %s: status %d, ran %v, body %q; want 403 %q", target, w.Code, ran, strings.TrimSpace(w.Body.String()), want)
		}
	}

	// Denial logging covers both MCP and the port proxy (use a fresh
	// principal+atespace pair so the 1 s rate limiter does not suppress it).
	if err := a.AuthorizePortProxy("oidc:c:team-b:port", "team-c"); err == nil {
		t.Error("AuthorizePortProxy(oidc:c:team-b:port, team-c) = nil, want error")
	}
	if logs.count("on MCP in atespace") == 0 {
		t.Error("expected at least one MCP denial log line")
	}
	if logs.count("on the port proxy in atespace") == 0 {
		t.Error("expected at least one port-proxy denial log line")
	}

	// Non-DNS-label id or atespace gets 400 before the policy lookup, also for
	// an unbound principal, and logs no denial.
	denialsBefore := logs.count("denied")
	if denialsBefore == 0 {
		t.Fatal("expected denialsBefore > 0 before bad-label check")
	}
	for _, target := range []string{
		"/v1alpha/envs/a%2Fb/mcp?atespace=team-a",
		"/v1alpha/envs/Bad_ID/mcp?atespace=team-a",
		"/v1alpha/envs/e1/mcp?atespace=a%2Fb",
		"/v1alpha/envs/e1/mcp?atespace=Team_A",
		"/v1alpha/envs/e1/mcp?atespace=%ZZ",
		"/v1alpha/envs/e1/mcp?atespace=team-a&atespace=team-b",
		"/v1alpha/envs/e1/mcp?foo=1;atespace=team-a",
	} {
		ran = false
		r := httptest.NewRequest(http.MethodPost, target, nil)
		r = r.WithContext(context.WithValue(r.Context(), principalKey{}, "oidc:c:nobody"))
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		if w.Code != http.StatusBadRequest || ran {
			t.Errorf("MCP %s as unbound principal: status %d, ran %v; want 400 and no handler", target, w.Code, ran)
		}
	}
	if got := logs.count("denied"); got != denialsBefore {
		t.Errorf("invalid MCP labels logged %d denial(s), want 0 (checked before policy lookup)", got-denialsBefore)
	}

	// WrapMCP fails closed (500) when no principal is in context.
	ran = false
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/v1alpha/envs/e1/mcp?atespace=team-a", nil))
	if w.Code != http.StatusInternalServerError || ran {
		t.Errorf("MCP without principal: status %d, handler ran %v; want 500 and no handler", w.Code, ran)
	}

	// AuthorizePortProxy fails closed for a non-DNS-label atespace even under "*".
	starAuthz, _, _ := newTestAuthorizer(t, "bindings: [{members: [token:static], atespaces: ['*']}]\n")
	for _, bad := range []string{"", "Team_A", "a/b", "*"} {
		if err := starAuthz.AuthorizePortProxy(PrincipalStaticToken, bad); err == nil {
			t.Errorf("AuthorizePortProxy(* policy, %q) = nil, want error", bad)
		}
	}
	// WrapMCP puts DefaultAtespace in context when the query omits it.
	var starAtespace string
	starMux := http.NewServeMux()
	starMux.Handle("/v1alpha/envs/{id}/mcp", starAuthz.WrapMCP(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		starAtespace, _ = ate.AtespaceFromContext(r.Context())
	})))
	sr := httptest.NewRequest(http.MethodPost, "/v1alpha/envs/e1/mcp", nil)
	sr = sr.WithContext(context.WithValue(sr.Context(), principalKey{}, PrincipalStaticToken))
	sw := httptest.NewRecorder()
	starMux.ServeHTTP(sw, sr)
	if sw.Code != http.StatusOK || starAtespace != DefaultAtespace {
		t.Errorf("MCP default atespace under *: status %d, context atespace %q; want 200 and %q", sw.Code, starAtespace, DefaultAtespace)
	}

	// Reload applies to both WrapMCP and AuthorizePortProxy on the next request.
	writePolicy(t, path, "bindings: [{members: [token:static], atespaces: [team-a]}]\n")
	if err := a.AuthorizePortProxy(PrincipalStaticToken, "team-a"); err != nil {
		t.Errorf("AuthorizePortProxy after reload: %v, want nil", err)
	}
	if err := a.AuthorizePortProxy("oidc:c:team-a:x", "team-a"); err == nil {
		t.Error("AuthorizePortProxy after reload: removed principal allowed")
	}
	ran = false
	r := httptest.NewRequest(http.MethodPost, "/v1alpha/envs/e1/mcp?atespace=team-a", nil)
	r = r.WithContext(context.WithValue(r.Context(), principalKey{}, PrincipalStaticToken))
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, r)
	if w.Code != http.StatusOK || !ran {
		t.Errorf("MCP after reload (bound token:static): status %d, ran %v; want 200 and handler", w.Code, ran)
	}
	ran = false
	r = httptest.NewRequest(http.MethodPost, "/v1alpha/envs/e1/mcp?atespace=team-a", nil)
	r = r.WithContext(context.WithValue(r.Context(), principalKey{}, "oidc:c:team-a:x"))
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, r)
	if w.Code != http.StatusForbidden || ran {
		t.Errorf("MCP after reload (removed oidc:c:team-a:x): status %d, ran %v; want 403 and no handler", w.Code, ran)
	}
}

// TestAE34CheckImagePullAuthz checks AE-34: authzRules registers CheckImagePull
// with templateAtespace so -authz-policy-file checks the resolved atespace
// before any control-plane call, rejects non-DNS-label atespaces with
// InvalidArgument, and lets bound principals reach the handler.
func TestAE34CheckImagePullAuthz(t *testing.T) {
	a, _, _ := newTestAuthorizer(t, teamAPolicy)
	s := newAuthzServer(t, a)
	env := ateenvv1alpha.NewEnvironmentServiceClient(s.conn)
	img := "example.com/img@sha256:" + strings.Repeat("a", 64)

	const deniedPrincipal = "oidc:c:team-b:x"
	const allowedPrincipal = "oidc:c:team-a:x"

	for name, tc := range map[string]struct {
		principal string
		req       *ateenvv1alpha.CheckImagePullRequest
		wantSpace string
	}{
		"unbound principal on template atespace": {
			deniedPrincipal,
			&ateenvv1alpha.CheckImagePullRequest{RootfsImage: img, Template: &ateenvv1alpha.Template{Atespace: "team-a"}},
			"team-a",
		},
		"bound principal on another request atespace": {
			allowedPrincipal,
			&ateenvv1alpha.CheckImagePullRequest{RootfsImage: img, Atespace: "team-b", Template: &ateenvv1alpha.Template{Atespace: "team-a"}},
			"team-b",
		},
		"bound principal falling back to default atespace": {
			allowedPrincipal,
			&ateenvv1alpha.CheckImagePullRequest{RootfsImage: img},
			DefaultAtespace,
		},
	} {
		_, err := env.CheckImagePull(principalCtx(t, tc.principal), tc.req)
		wantDenied(t, name, err, tc.principal, tc.wantSpace)
	}

	// Non-DNS-label resolved atespace is InvalidArgument before policy lookup.
	_, err := env.CheckImagePull(principalCtx(t, deniedPrincipal), &ateenvv1alpha.CheckImagePullRequest{
		RootfsImage: img,
		Template:    &ateenvv1alpha.Template{Atespace: "Bad_Space"},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("non-DNS-label atespace: err = %v, want InvalidArgument", err)
	}
	s.checkNoCalls(t, "denied or invalid CheckImagePull")

	// Bound principal on team-a reaches the handler and contacts the control plane.
	ctx, cancel := context.WithTimeout(principalCtx(t, allowedPrincipal), time.Second)
	defer cancel()
	_, err = env.CheckImagePull(ctx, &ateenvv1alpha.CheckImagePullRequest{
		RootfsImage: img,
		Atespace:    "team-a",
	})
	if status.Code(err) == codes.PermissionDenied {
		t.Fatalf("CheckImagePull for bound principal: %v", err)
	}
	if s.control.Load() == 0 {
		t.Errorf("allowed CheckImagePull made no control-plane connection (err %v)", err)
	}
}

// TestSN12SnapshotRPCAuthzPolicy checks SN-12: CreateSnapshot, GetSnapshot,
// ListSnapshots, and DeleteSnapshot are registered in authzRules with
// requestAtespace. Unbound principals get PermissionDenied before any
// Substrate or Kubernetes call (even with a non-DNS-label id), a non-DNS-label
// atespace gets InvalidArgument before the policy lookup, and a bound
// principal gets InvalidArgument for a non-DNS-label id in the handler and
// reaches the control plane for a valid request.
func TestSN12SnapshotRPCAuthzPolicy(t *testing.T) {
	a, _, _ := newTestAuthorizer(t, teamAPolicy)
	s := newAuthzServer(t, a)
	env := ateenvv1alpha.NewEnvironmentServiceClient(s.conn)

	const deniedPrincipal = "oidc:c:team-b:x"
	const allowedPrincipal = "oidc:c:team-a:x"

	rpcs := []struct {
		name  string
		hasID bool
		call  func(ctx context.Context, atespace, id string) error
	}{
		{
			name:  "CreateSnapshot",
			hasID: true,
			call: func(ctx context.Context, atespace, id string) error {
				_, err := env.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
					Id: id, Atespace: atespace, SourceEnvironmentId: "src",
				})
				return err
			},
		},
		{
			name:  "GetSnapshot",
			hasID: true,
			call: func(ctx context.Context, atespace, id string) error {
				_, err := env.GetSnapshot(ctx, &ateenvv1alpha.GetSnapshotRequest{Id: id, Atespace: atespace})
				return err
			},
		},
		{
			name:  "ListSnapshots",
			hasID: false,
			call: func(ctx context.Context, atespace, _ string) error {
				_, err := env.ListSnapshots(ctx, &ateenvv1alpha.ListSnapshotsRequest{Atespace: atespace})
				return err
			},
		},
		{
			name:  "DeleteSnapshot",
			hasID: true,
			call: func(ctx context.Context, atespace, id string) error {
				_, err := env.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: id, Atespace: atespace})
				return err
			},
		},
	}

	for _, rpc := range rpcs {
		// Unbound principal gets PermissionDenied, even with a bad snapshot id.
		wantDenied(t, rpc.name+" unbound on team-a",
			rpc.call(principalCtx(t, deniedPrincipal), "team-a", "Bad_ID"),
			deniedPrincipal, "team-a")
		wantDenied(t, rpc.name+" bound on team-b",
			rpc.call(principalCtx(t, allowedPrincipal), "team-b", "snap-1"),
			allowedPrincipal, "team-b")
		wantDenied(t, rpc.name+" default atespace",
			rpc.call(principalCtx(t, allowedPrincipal), "", "snap-1"),
			allowedPrincipal, DefaultAtespace)

		// Non-DNS-label atespace gets InvalidArgument before the policy lookup.
		if err := rpc.call(principalCtx(t, deniedPrincipal), "Bad_Space", "snap-1"); status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s non-DNS-label atespace: err = %v, want InvalidArgument", rpc.name, err)
		}

		// Bound principal with a non-DNS-label id gets InvalidArgument in the handler.
		if rpc.hasID {
			if err := rpc.call(principalCtx(t, allowedPrincipal), "team-a", "Bad_ID"); status.Code(err) != codes.InvalidArgument {
				t.Errorf("%s non-DNS-label id: err = %v, want InvalidArgument", rpc.name, err)
			}
		}
	}
	s.checkNoCalls(t, "denied or invalid snapshot RPCs")

	// Bound principal on team-a reaches the handler and contacts the control plane.
	for _, rpc := range rpcs {
		ctx, cancel := context.WithTimeout(principalCtx(t, allowedPrincipal), time.Second)
		err := rpc.call(ctx, "team-a", "snap-1")
		cancel()
		if status.Code(err) == codes.PermissionDenied || status.Code(err) == codes.InvalidArgument {
			t.Errorf("%s for bound principal: unexpected %v", rpc.name, err)
		}
	}
	if s.control.Load() == 0 {
		t.Error("allowed snapshot RPCs made no control-plane connection")
	}
}

// TestSN17SetSnapshotTimeToLiveAuthzPolicy checks SN-17 (and SN-12, CA-8,
// CA-28, CA-31): SetSnapshotTimeToLive is registered in authzRules with
// requestAtespace. Unbound principals get PermissionDenied before any
// Substrate or Kubernetes call, a non-DNS-label atespace gets InvalidArgument
// before the policy lookup, and a bound principal gets InvalidArgument for a
// non-DNS-label id, FailedPrecondition with the store off, and reaches the
// control plane with the store on.
func TestSN17SetSnapshotTimeToLiveAuthzPolicy(t *testing.T) {
	const deniedPrincipal = "oidc:c:team-b:x"
	const allowedPrincipal = "oidc:c:team-a:x"
	a, _, _ := newTestAuthorizer(t, teamAPolicy)

	call := func(env ateenvv1alpha.EnvironmentServiceClient, ctx context.Context, atespace, id string) error {
		_, err := env.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
			Id: id, Atespace: atespace, TimeToLive: durationpb.New(time.Minute),
		})
		return err
	}

	// Store off: unbound gets PermissionDenied before the store check; bound
	// gets FailedPrecondition without contacting the control plane.
	off := newAuthzServer(t, a)
	offEnv := ateenvv1alpha.NewEnvironmentServiceClient(off.conn)
	wantDenied(t, "store off unbound",
		call(offEnv, principalCtx(t, deniedPrincipal), "team-a", "snap-1"),
		deniedPrincipal, "team-a")
	if err := call(offEnv, principalCtx(t, allowedPrincipal), "team-a", "snap-1"); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("store off bound: err = %v, want FailedPrecondition", err)
	}
	off.checkNoCalls(t, "SetSnapshotTimeToLive with store off")

	// Store on: denied and invalid calls make zero control-plane and zero
	// Kubernetes calls; a bound valid call reaches the control plane.
	on := newAuthzServer(t, a)
	kube := fake.NewSimpleClientset()
	on.srv.SnapshotStore = snapstore.New(kube.CoreV1().ConfigMaps("ate-env"), "ate-env")
	onEnv := ateenvv1alpha.NewEnvironmentServiceClient(on.conn)

	wantDenied(t, "unbound on team-a",
		call(onEnv, principalCtx(t, deniedPrincipal), "team-a", "Bad_ID"),
		deniedPrincipal, "team-a")
	wantDenied(t, "bound on team-b",
		call(onEnv, principalCtx(t, allowedPrincipal), "team-b", "snap-1"),
		allowedPrincipal, "team-b")
	wantDenied(t, "default atespace",
		call(onEnv, principalCtx(t, allowedPrincipal), "", "snap-1"),
		allowedPrincipal, DefaultAtespace)
	if err := call(onEnv, principalCtx(t, deniedPrincipal), "Bad_Space", "snap-1"); status.Code(err) != codes.InvalidArgument {
		t.Errorf("non-DNS-label atespace: err = %v, want InvalidArgument", err)
	}
	if err := call(onEnv, principalCtx(t, allowedPrincipal), "team-a", "Bad_ID"); status.Code(err) != codes.InvalidArgument {
		t.Errorf("non-DNS-label id: err = %v, want InvalidArgument", err)
	}
	on.checkNoCalls(t, "denied or invalid SetSnapshotTimeToLive")
	if actions := kube.Actions(); len(actions) != 0 {
		t.Errorf("denied or invalid SetSnapshotTimeToLive made %d Kubernetes calls: %v", len(actions), actions)
	}

	ctx, cancel := context.WithTimeout(principalCtx(t, allowedPrincipal), time.Second)
	err := call(onEnv, ctx, "team-a", "snap-1")
	cancel()
	if code := status.Code(err); code == codes.PermissionDenied || code == codes.InvalidArgument || code == codes.FailedPrecondition {
		t.Errorf("SetSnapshotTimeToLive for bound principal: unexpected %v", err)
	}
	if on.control.Load() == 0 {
		t.Error("allowed SetSnapshotTimeToLive made no control-plane connection")
	}
}
