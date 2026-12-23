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

package apiservice_test

import (
	"context"
	"crypto/tls"
	"net"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	"github.com/agent-substrate/env/internal/internaltest/fakerouter"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

// mintStaticToken is the static token of the mint tests. aliceToken and
// bobToken are named tokens.
const mintStaticToken = "static-token-value"

// mintOptions configure newMintEnv.
type mintOptions struct {
	keys         string   // the key file, empty for no -port-capability-key-file
	policy       string   // the policy file, empty for no -authz-policy-file
	portProxyOff bool     // -atenet-connect empty
	atespaces    []string // -port-proxy-atespaces, empty for any
}

// mintEnv is an EnvironmentService with the static token file, the named
// tokens file of alice and bob, and mintOptions, served over gRPC as main serves it:
// the Authenticator's interceptor, then the Authorizer's.
type mintEnv struct {
	client       ateenvv1alpha.EnvironmentServiceClient
	auth         *apiservice.Authenticator
	keysPath     string
	staticPath   string // -auth-token-file, holding mintStaticToken
	tokensPath   string // -auth-tokens-file
	router       *fakerouter.Router
	controlCalls atomic.Int32 // every call to the fake control plane
}

func newMintEnv(t *testing.T, o mintOptions) *mintEnv {
	t.Helper()
	e := &mintEnv{}
	control := fakecontrol.New()
	controlAddr, stopControl, err := control.Serve()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stopControl)
	countUnary := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		e.controlCalls.Add(1)
		return invoker(ctx, method, req, reply, cc, opts...)
	}
	countStream := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		e.controlCalls.Add(1)
		return streamer(ctx, desc, cc, method, opts...)
	}
	// The fake serves a certificate no client can verify, as ate.Options
	// SkipVerify expects.
	controlConn, err := grpc.NewClient(controlAddr,
		grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{InsecureSkipVerify: true})),
		grpc.WithUnaryInterceptor(countUnary), grpc.WithStreamInterceptor(countStream))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { controlConn.Close() })
	e.router = fakerouter.New()
	routerAddr, stopRouter := e.router.Serve()
	t.Cleanup(stopRouter)

	srv := apiservice.New(ate.NewControlClient(ateapipb.NewControlClient(controlConn)), routerAddr, "")
	t.Cleanup(srv.Close)
	srv.Info.PortProxy = !o.portProxyOff
	srv.PortProxyAtespaces = o.atespaces
	if o.keys != "" {
		srv.PortCapabilityKeys, e.keysPath = newCapKeys(t, o.keys, t.Logf)
	}
	e.staticPath = filepath.Join(t.TempDir(), "token")
	writeTokens(t, e.staticPath, mintStaticToken+"\n")
	static, err := apiservice.NewBearerAuthFromFile(e.staticPath)
	if err != nil {
		t.Fatal(err)
	}
	e.tokensPath = filepath.Join(t.TempDir(), "tokens")
	writeTokens(t, e.tokensPath, "alice: "+aliceToken+"\nbob: "+bobToken+"\n")
	named, err := apiservice.NewNamedTokensFromFile(e.tokensPath, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	e.auth = apiservice.NewAuthenticator(static, named, false, nil, srv.PortCapabilityKeys)
	unary := []grpc.UnaryServerInterceptor{e.auth.UnaryInterceptor()}
	if o.policy != "" {
		policyPath := filepath.Join(t.TempDir(), "policy.yaml")
		writeTokens(t, policyPath, o.policy)
		authz, err := apiservice.NewAuthorizer(policyPath, t.Logf)
		if err != nil {
			t.Fatal(err)
		}
		unary = append(unary, authz.UnaryInterceptor())
	}
	gs := grpc.NewServer(grpc.ChainUnaryInterceptor(unary...))
	srv.Register(gs)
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
	e.client = ateenvv1alpha.NewEnvironmentServiceClient(conn)
	return e
}

// mint calls MintPortCapability with the bearer token.
func (e *mintEnv) mint(token string, req *ateenvv1alpha.MintPortCapabilityRequest) (*ateenvv1alpha.MintPortCapabilityResponse, error) {
	ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+token)
	return e.client.MintPortCapability(ctx, req)
}

// env1Port8000 is a request for env1:8000 in the default atespace.
func env1Port8000() *ateenvv1alpha.MintPortCapabilityRequest {
	return &ateenvv1alpha.MintPortCapabilityRequest{Id: "env1", Port: 8000}
}

// wantMintCode fails t unless the mint of req with token gets code, no
// capability, and a message that holds each of msgs.
func wantMintCode(t *testing.T, e *mintEnv, what, token string, req *ateenvv1alpha.MintPortCapabilityRequest, code codes.Code, msgs ...string) {
	t.Helper()
	resp, err := e.mint(token, req)
	if status.Code(err) != code || resp != nil {
		t.Errorf("%s: got %v, %v; want %v", what, resp, err, code)
		return
	}
	for _, m := range msgs {
		if !strings.Contains(status.Convert(err).Message(), m) {
			t.Errorf("%s: message %q does not name %q", what, status.Convert(err).Message(), m)
		}
	}
}

// TestCA60MintDefaultTTL checks CA-60: the expiry is the call's time in
// whole seconds plus time_to_live, one hour when it is unset or zero, the
// capability carries that expiry and is signed with the first key, and it
// authenticates as the caller at the port proxy check.
func TestCA60MintDefaultTTL(t *testing.T) {
	e := newMintEnv(t, mintOptions{keys: keysYAML("k1", "k2")})
	for name, tc := range map[string]struct {
		ttl  *durationpb.Duration
		want time.Duration
	}{
		"unset":         {nil, time.Hour},
		"zero":          {durationpb.New(0), time.Hour},
		"60s":           {durationpb.New(time.Minute), time.Minute},
		"604500s":       {durationpb.New(604500 * time.Second), 604500 * time.Second},
		"two hours":     {durationpb.New(2 * time.Hour), 2 * time.Hour},
		"whole seconds": {&durationpb.Duration{Seconds: 90}, 90 * time.Second},
	} {
		req := env1Port8000()
		req.TimeToLive = tc.ttl
		before := time.Now().Unix()
		resp, err := e.mint(mintStaticToken, req)
		after := time.Now().Unix()
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		exp := resp.GetExpireTime().AsTime()
		secs := int64(tc.want / time.Second)
		if exp.Nanosecond() != 0 || exp.Unix() < before+secs || exp.Unix() > after+secs {
			t.Errorf("%s: expire_time %v, want whole seconds in [%d, %d]", name, exp, before+secs, after+secs)
		}
		parts := strings.Split(resp.GetCapability(), ".")
		if len(parts) != 5 || parts[0] != "v2" || parts[1] != strconv.FormatInt(exp.Unix(), 10) || parts[2] != "k1" {
			t.Errorf("%s: capability %q, want v2 of k1 that expires at %d", name, resp.GetCapability(), exp.Unix())
		}
		wantPrincipal(t, e.auth, name, resp.GetCapability(), apiservice.PrincipalStaticToken)
	}
	resp, err := e.mint(aliceToken, &ateenvv1alpha.MintPortCapabilityRequest{Id: "env1", Atespace: "ate-env", Port: 8000})
	if err != nil {
		t.Fatal(err)
	}
	wantPrincipal(t, e.auth, "token:alice", resp.GetCapability(), "token:alice")
	if _, err := e.auth.CheckCapability(resp.GetCapability(), "ate-env", "env1", 8001); status.Code(err) != codes.Unauthenticated {
		t.Errorf("token:alice capability on port 8001: %v, want Unauthenticated", err)
	}
}

// mintPolicy binds token:static to ate-env and team-b, and token:alice to
// nothing that the mint tests ask for.
const mintPolicy = `bindings:
  - members: [token:static]
    atespaces: [ate-env, team-b]
  - members: [token:bob]
    atespaces: [team-c]
`

// TestCA61MintDeniedUnbound checks CA-61: MintPortCapability is authorized
// on the request's atespace, ate-env when empty, and a principal that is not
// bound to it gets PermissionDenied and no capability.
func TestCA61MintDeniedUnbound(t *testing.T) {
	e := newMintEnv(t, mintOptions{keys: keysYAML("k1"), policy: mintPolicy, atespaces: []string{"ate-env", "team-b", "team-c"}})
	wantMintCode(t, e, "token:alice on the default atespace", aliceToken, env1Port8000(), codes.PermissionDenied, "token:alice", "ate-env")
	wantMintCode(t, e, "token:bob on ate-env", bobToken, &ateenvv1alpha.MintPortCapabilityRequest{Id: "env1", Atespace: "ate-env", Port: 8000}, codes.PermissionDenied, "token:bob", "ate-env")
	wantMintCode(t, e, "token:static on team-c", mintStaticToken, &ateenvv1alpha.MintPortCapabilityRequest{Id: "env1", Atespace: "team-c", Port: 8000}, codes.PermissionDenied, "token:static", "team-c")
	if _, err := e.mint(mintStaticToken, env1Port8000()); err != nil {
		t.Errorf("token:static on the default atespace: %v", err)
	}
	if _, err := e.mint(bobToken, &ateenvv1alpha.MintPortCapabilityRequest{Id: "env1", Atespace: "team-c", Port: 8000}); err != nil {
		t.Errorf("token:bob on team-c: %v", err)
	}
}

// TestCA61MintNoControlPlaneCall checks CA-61 and decision CA-V: a mint,
// allowed or denied, makes no control-plane call and no router call, also
// for an environment that does not exist.
func TestCA61MintNoControlPlaneCall(t *testing.T) {
	e := newMintEnv(t, mintOptions{keys: keysYAML("k1"), policy: mintPolicy, atespaces: []string{"ate-env", "team-b"}})
	before := e.controlCalls.Load()
	for _, id := range []string{"env1", "never-created"} {
		if _, err := e.mint(mintStaticToken, &ateenvv1alpha.MintPortCapabilityRequest{Id: id, Port: 8000}); err != nil {
			t.Errorf("allowed mint for %s: %v", id, err)
		}
		if _, err := e.mint(aliceToken, &ateenvv1alpha.MintPortCapabilityRequest{Id: id, Port: 8000}); status.Code(err) != codes.PermissionDenied {
			t.Errorf("denied mint for %s: %v, want PermissionDenied", id, err)
		}
	}
	if n := e.controlCalls.Load() - before; n != 0 {
		t.Errorf("mints made %d control-plane calls, want 0", n)
	}
	if n := e.router.AcceptedConns(); n != 0 {
		t.Errorf("mints dialed the router %d times, want 0", n)
	}
}

// TestCA62MintInvalidArgument checks CA-62: a negative, fractional, 1 to 59
// second or too long time_to_live, a port outside 1 to 65535, and an id or
// atespace that is not a DNS label get InvalidArgument and no capability.
func TestCA62MintInvalidArgument(t *testing.T) {
	e := newMintEnv(t, mintOptions{keys: keysYAML("k1"), atespaces: []string{"ate-env"}})
	ttl := func(d *durationpb.Duration) *ateenvv1alpha.MintPortCapabilityRequest {
		return &ateenvv1alpha.MintPortCapabilityRequest{Id: "env1", Port: 8000, TimeToLive: d}
	}
	for name, req := range map[string]*ateenvv1alpha.MintPortCapabilityRequest{
		"ttl -1s":          ttl(durationpb.New(-time.Second)),
		"ttl -500ms":       ttl(durationpb.New(-500 * time.Millisecond)),
		"ttl 500ms":        ttl(durationpb.New(500 * time.Millisecond)),
		"ttl 1.5s":         ttl(durationpb.New(1500 * time.Millisecond)),
		"ttl 60.5s":        ttl(durationpb.New(60500 * time.Millisecond)),
		"ttl 1s":           ttl(durationpb.New(time.Second)),
		"ttl 59s":          ttl(durationpb.New(59 * time.Second)),
		"ttl 604501s":      ttl(durationpb.New(604501 * time.Second)),
		"ttl seven days":   ttl(durationpb.New(7 * 24 * time.Hour)),
		"ttl mixed signs":  ttl(&durationpb.Duration{Seconds: 60, Nanos: -1}),
		"port 0":           {Id: "env1", Port: 0},
		"port -1":          {Id: "env1", Port: -1},
		"port 65536":       {Id: "env1", Port: 65536},
		"empty id":         {Port: 8000},
		"id with a dot":    {Id: "env1.x", Port: 8000},
		"uppercase id":     {Id: "Env1", Port: 8000},
		"long id":          {Id: strings.Repeat("a", 64), Port: 8000},
		"atespace with _":  {Id: "env1", Atespace: "team_b", Port: 8000},
		"long atespace":    {Id: "env1", Atespace: strings.Repeat("a", 64), Port: 8000},
		"atespace with /":  {Id: "env1", Atespace: "a/b", Port: 8000},
		"id with a colon":  {Id: "env1:8000", Port: 8000},
		"id with a space":  {Id: "env 1", Port: 8000},
		"atespace leading": {Id: "env1", Atespace: "-a", Port: 8000},
	} {
		wantMintCode(t, e, name, mintStaticToken, req, codes.InvalidArgument)
	}
	for name, req := range map[string]*ateenvv1alpha.MintPortCapabilityRequest{
		"port 1":     {Id: "env1", Port: 1},
		"port 65535": {Id: "env1", Port: 65535},
		"ttl 60s":    ttl(durationpb.New(60 * time.Second)),
	} {
		if _, err := e.mint(mintStaticToken, req); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// TestCA68MintNeedsKeyFile checks CA-68: without -port-capability-key-file
// the RPC answers FailedPrecondition that names the flag.
func TestCA68MintNeedsKeyFile(t *testing.T) {
	e := newMintEnv(t, mintOptions{})
	wantMintCode(t, e, "no key file", mintStaticToken, env1Port8000(), codes.FailedPrecondition, "-port-capability-key-file")
}

// TestCA68ServerInfoFeature checks CA-68: GetServerInfo lists
// port_capability_mint with -port-capability-key-file, also while the file
// holds an empty list, and not without the flag.
func TestCA68ServerInfoFeature(t *testing.T) {
	for name, tc := range map[string]struct {
		keys string
		want bool
	}{
		"no key file": {"", false},
		"one key":     {keysYAML("k1"), true},
		"empty list":  {keysYAML(), true},
	} {
		e := newMintEnv(t, mintOptions{keys: tc.keys})
		ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+mintStaticToken)
		info, err := e.client.GetServerInfo(ctx, &ateenvv1alpha.GetServerInfoRequest{})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got := slices.Contains(info.GetFeatures(), apiservice.FeaturePortCapabilityMint); got != tc.want {
			t.Errorf("%s: features %q list %s = %v, want %v", name, info.GetFeatures(), apiservice.FeaturePortCapabilityMint, got, tc.want)
		}
	}
	if apiservice.FeaturePortCapabilityMint != "port_capability_mint" {
		t.Errorf("FeaturePortCapabilityMint = %q", apiservice.FeaturePortCapabilityMint)
	}
}

// TestCA72MintOutsidePortProxyAtespaces checks CA-72: a caller bound to an
// atespace outside -port-proxy-atespaces gets FailedPrecondition that names
// the flag, after the policy check: an unbound caller gets PermissionDenied.
func TestCA72MintOutsidePortProxyAtespaces(t *testing.T) {
	e := newMintEnv(t, mintOptions{keys: keysYAML("k1"), policy: mintPolicy, atespaces: []string{"ate-env"}})
	teamB := &ateenvv1alpha.MintPortCapabilityRequest{Id: "env1", Atespace: "team-b", Port: 8000}
	wantMintCode(t, e, "token:static on team-b", mintStaticToken, teamB, codes.FailedPrecondition, "-port-proxy-atespaces", "team-b")
	wantMintCode(t, e, "token:alice on team-b", aliceToken, teamB, codes.PermissionDenied, "token:alice")
	if _, err := e.mint(mintStaticToken, env1Port8000()); err != nil {
		t.Errorf("token:static on ate-env: %v", err)
	}
}

// TestCA72MintPortProxyOff checks CA-72: with the port proxy off, a bound
// caller gets FailedPrecondition that names -atenet-connect, after the
// policy check.
func TestCA72MintPortProxyOff(t *testing.T) {
	e := newMintEnv(t, mintOptions{keys: keysYAML("k1"), policy: mintPolicy, portProxyOff: true})
	wantMintCode(t, e, "token:static", mintStaticToken, env1Port8000(), codes.FailedPrecondition, "-atenet-connect")
	wantMintCode(t, e, "token:alice", aliceToken, env1Port8000(), codes.PermissionDenied, "token:alice")
}
