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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gke-labs/env-rl/internal/ate"
	"github.com/gke-labs/env-rl/internal/internaltest/fakecontrol"
	ateenvv1alpha "github.com/gke-labs/env-rl/proto/ateenv/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"pgregory.net/rapid"
)

// ae47Label is a DNS-1123 label, written from RFC 1123 without the code
// under test: one to 63 lowercase alphanumerics or '-', starting and ending
// with an alphanumeric. ae47Valid adds the length bound.
var ae47Label = regexp.MustCompile(`^[a-z0-9]$|^[a-z0-9][a-z0-9-]*[a-z0-9]$`)

func ae47Valid(s string) bool { return len(s) <= 63 && ae47Label.MatchString(s) }

// ae47Want returns the ate-target-actor that a guest call with ids and
// atespaces as its x-env-id and x-env-atespace values must send, or false
// when it must fail with InvalidArgument before any router request (AE-47).
func ae47Want(ids, atespaces []string) (string, bool) {
	if len(ids) != 1 || !ae47Valid(ids[0]) || len(atespaces) > 1 {
		return "", false
	}
	space := "ate-env"
	if len(atespaces) == 1 && atespaces[0] != "" {
		space = atespaces[0]
	}
	if !ae47Valid(space) {
		return "", false
	}
	return space + "/" + ids[0], true
}

// ae47Router stands in for the atenet router. fakerouter keeps only the
// part of ate-target-actor after the first '/' and answers 404 for an id
// it does not know, so it would hide the atespace half of a reference.
// ae47Router records the ate-target-actor values of every request it gets
// and answers each with grpc-status NotFound, which the wake probe takes
// as an awake guest, or with Unavailable when asleep.
type ae47Router struct {
	// asleep makes the router answer Unavailable, as for an actor that is
	// not running, so ensureAwake reads the actor from the control plane.
	asleep bool

	mu     sync.Mutex
	actors [][]string
	conns  atomic.Int64
}

func (r *ae47Router) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	r.actors = append(r.actors, slices.Clone(req.Header.Values(ate.TargetActorHeader)))
	r.mu.Unlock()
	w.Header().Set("Content-Type", "application/grpc")
	if r.asleep {
		w.Header().Set("Grpc-Status", "14")
		w.Header().Set("Grpc-Message", "ae47 router: actor asleep")
	} else {
		w.Header().Set("Grpc-Status", "5")
		w.Header().Set("Grpc-Message", "ae47 router")
	}
	w.WriteHeader(http.StatusOK)
}

// take returns the requests recorded since the last take and the number
// of router connections accepted since then.
func (r *ae47Router) take() ([][]string, int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	got := r.actors
	r.actors = nil
	return got, r.conns.Swap(0)
}

func (r *ae47Router) serve(t *testing.T) string {
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	srv := httptest.NewUnstartedServer(r)
	srv.Config.Protocols = &protocols
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			r.conns.Add(1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)
	return strings.TrimPrefix(srv.URL, "http://")
}

// ae47MDKey carries the metadata of a case as JSON pairs. gRPC clients
// refuse header values such as NUL, so ae47Inject puts the pairs in the
// incoming context on the server side, in place of the wire metadata. A
// call without it keeps its wire metadata (TestAE47GuestRoutingIDsOnTheWire).
const ae47MDKey = "ae47-md-bin"

func ae47Inject(ctx context.Context) context.Context {
	ctx = context.WithValue(ctx, principalKey{}, PrincipalStaticToken)
	in, _ := metadata.FromIncomingContext(ctx)
	v := in.Get(ae47MDKey)
	if len(v) != 1 {
		return ctx
	}
	var pairs []string
	if err := json.Unmarshal([]byte(v[0]), &pairs); err != nil {
		panic(err)
	}
	md := metadata.MD{}
	for i := 0; i+1 < len(pairs); i += 2 {
		md.Append(pairs[i], pairs[i+1])
	}
	return metadata.NewIncomingContext(ctx, md)
}

type ae47Stream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s ae47Stream) Context() context.Context { return s.ctx }

// ae47Opts configures the Server of one variant.
type ae47Opts struct {
	routerAddr string
	poolSize   int
	// policy adds the Authorizer of a policy that lets token:static use
	// every atespace.
	policy   bool
	reactive bool
	// control, when set, backs the Server's ate client, which ensureAwake
	// reads when the router answers Unavailable.
	control *fakecontrol.Server
}

// ae47Server serves a Server with o over gRPC and returns a client
// connection to it.
func ae47Server(t *testing.T, o ae47Opts) *grpc.ClientConn {
	var client *ate.Client
	if o.control != nil {
		addr, stop, err := o.control.Serve()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(stop)
		if client, err = ate.New(ate.Options{ControlAddr: addr, RouterAddr: o.routerAddr, SkipVerify: true}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { client.Close() })
	}
	s := New(client, o.routerAddr, "")
	s.RouterPoolSize = o.poolSize
	s.ReactiveWake = o.reactive
	t.Cleanup(s.Close)
	unary := []grpc.UnaryServerInterceptor{func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		return h(ae47Inject(ctx), req)
	}}
	stream := []grpc.StreamServerInterceptor{func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, h grpc.StreamHandler) error {
		return h(srv, ae47Stream{ss, ae47Inject(ss.Context())})
	}}
	if o.policy {
		a, _, _ := newTestAuthorizer(t, "bindings: [{members: [token:static], atespaces: ['*']}]\n")
		unary = append(unary, a.UnaryInterceptor())
		stream = append(stream, a.StreamInterceptor())
	}
	gs := grpc.NewServer(grpc.ChainUnaryInterceptor(unary...), grpc.ChainStreamInterceptor(stream...))
	s.Register(gs)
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
	return conn
}

// ae47Method is one ProcessService or FileSystemService method.
type ae47Method struct {
	name   string
	stream *grpc.StreamDesc // nil for a unary method
}

// ae47Methods lists every method of ProcessService and FileSystemService
// from their service descriptors.
func ae47Methods() []ae47Method {
	var ms []ae47Method
	for _, svc := range []grpc.ServiceDesc{ateenvv1alpha.ProcessService_ServiceDesc, ateenvv1alpha.FileSystemService_ServiceDesc} {
		for _, m := range svc.Methods {
			ms = append(ms, ae47Method{name: "/" + svc.ServiceName + "/" + m.MethodName})
		}
		for _, st := range svc.Streams {
			ms = append(ms, ae47Method{
				name:   "/" + svc.ServiceName + "/" + st.StreamName,
				stream: &grpc.StreamDesc{StreamName: st.StreamName, ServerStreams: st.ServerStreams, ClientStreams: st.ClientStreams},
			})
		}
	}
	return ms
}

// call sends one empty request message to m on conn with pairs as the
// call's metadata and returns the call's error.
func (m ae47Method) call(conn *grpc.ClientConn, pairs []string) error {
	enc, err := json.Marshal(pairs)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, ae47MDKey, string(enc))
	if m.stream == nil {
		return conn.Invoke(ctx, m.name, &emptypb.Empty{}, &emptypb.Empty{})
	}
	cs, err := conn.NewStream(ctx, m.stream, m.name)
	if err != nil {
		return err
	}
	_ = cs.SendMsg(&emptypb.Empty{})
	_ = cs.CloseSend()
	for {
		if err := cs.RecvMsg(&emptypb.Empty{}); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

// ae47Case is the routing metadata of one guest call.
type ae47Case struct {
	ids, atespaces []string
}

func (c ae47Case) pairs() []string {
	var p []string
	for _, v := range c.ids {
		p = append(p, "x-env-id", v)
	}
	for _, v := range c.atespaces {
		p = append(p, "x-env-atespace", v)
	}
	return p
}

// ae47Variant is one Server configuration and the router it dials.
type ae47Variant struct {
	name   string
	conn   *grpc.ClientConn
	router *ae47Router
	// noRouter: the Server has no router address and answers a valid call
	// with FailedPrecondition, so a check placed after routerConn shows.
	noRouter bool
	// control backs the asleep variant: a valid call reads the actor (which
	// does not exist, so the wake ends with NotFound) and an invalid call
	// must not reach the control plane.
	control *fakecontrol.Server
}

// ae47Check runs every method once with c on v and returns an error for
// the first call that breaks AE-47. valid reports what ae47Want expected.
func ae47Check(v ae47Variant, methods []ae47Method, c ae47Case) (valid bool, err error) {
	want, valid := ae47Want(c.ids, c.atespaces)
	for _, m := range methods {
		v.router.take()
		gets, resumes := 0, 0
		if v.control != nil {
			gets, resumes = v.control.Gets(), v.control.Resumes()
		}
		callErr := m.call(v.conn, c.pairs())
		got, conns := v.router.take()
		if v.control != nil {
			gets, resumes = v.control.Gets()-gets, v.control.Resumes()-resumes
		}
		if !valid {
			if status.Code(callErr) != codes.InvalidArgument || len(got) != 0 || conns != 0 || gets != 0 || resumes != 0 {
				return valid, fmt.Errorf("%s with ids %q, atespaces %q: err = %v, router requests %q, new router conns %d, control-plane reads %d, resumes %d; want InvalidArgument and no router request or conn and no control-plane call",
					m.name, c.ids, c.atespaces, callErr, got, conns, gets, resumes)
			}
			continue
		}
		if v.control != nil && gets == 0 {
			return valid, fmt.Errorf("%s with ids %q, atespaces %q on an asleep router: err = %v, no control-plane read; want the wake to read the actor",
				m.name, c.ids, c.atespaces, callErr)
		}
		if v.noRouter {
			if status.Code(callErr) != codes.FailedPrecondition || len(got) != 0 {
				return valid, fmt.Errorf("%s with ids %q, atespaces %q and no router address: err = %v, router requests %q; want FailedPrecondition",
					m.name, c.ids, c.atespaces, callErr, got)
			}
			continue
		}
		if status.Code(callErr) != codes.NotFound || len(got) == 0 {
			return valid, fmt.Errorf("%s with ids %q, atespaces %q: err = %v, router requests %q; want the router's NotFound",
				m.name, c.ids, c.atespaces, callErr, got)
		}
		for i, actors := range got {
			if len(actors) != 1 || actors[0] != want {
				return valid, fmt.Errorf("%s with ids %q, atespaces %q: router request %d has %s %q, want [%q]",
					m.name, c.ids, c.atespaces, i, ate.TargetActorHeader, actors, want)
			}
		}
	}
	return valid, nil
}

// TestAE47GuestRoutingIDs checks AE-47: for any x-env-id and
// x-env-atespace metadata, every ProcessService and FileSystemService call
// either fails with InvalidArgument before any router request or connection
// (so before any wake probe) or control-plane call, or sends each router
// request exactly one
// ate-target-actor, <atespace>/<id>, where both parts are DNS labels. It
// holds with or without -authz-policy-file, with or without
// -router-pool-size, under -reactive-wake, with no router address, and when
// the router answers Unavailable so the wake reads the control plane. ae47Want is the oracle, from an RFC 1123 regex of its
// own.
func TestAE47GuestRoutingIDs(t *testing.T) {
	router := &ae47Router{}
	addr := router.serve(t)
	var variants []ae47Variant
	for _, policy := range []bool{false, true} {
		for _, pool := range []int{0, 2} {
			variants = append(variants, ae47Variant{
				name:   fmt.Sprintf("policy=%v pool=%d", policy, pool),
				conn:   ae47Server(t, ae47Opts{routerAddr: addr, poolSize: pool, policy: policy}),
				router: router,
			})
		}
	}
	variants = append(variants,
		ae47Variant{
			name:   "reactive wake pool=2",
			conn:   ae47Server(t, ae47Opts{routerAddr: addr, poolSize: 2, reactive: true}),
			router: router,
		},
		ae47Variant{name: "no router address", conn: ae47Server(t, ae47Opts{}), router: router, noRouter: true},
	)
	asleep := &ae47Router{asleep: true}
	control := fakecontrol.New()
	variants = append(variants, ae47Variant{
		name:    "asleep router with control plane",
		conn:    ae47Server(t, ae47Opts{routerAddr: asleep.serve(t), control: control}),
		router:  asleep,
		control: control,
	})
	methods := ae47Methods()
	if len(methods) != 8 {
		t.Fatalf("ProcessService and FileSystemService have %d methods, want 8; update AE-47", len(methods))
	}

	// The examples cover each class whatever rapid draws, including the
	// collision of ("a", "b/c") and ("a/b", "c") on "a/b/c".
	examples := []ae47Case{
		{ids: []string{"e1"}},
		{ids: []string{"e1"}, atespaces: []string{""}},
		{ids: []string{"e1"}, atespaces: []string{"team-a"}},
		{ids: []string{strings.Repeat("a", 63)}, atespaces: []string{strings.Repeat("b", 63)}},
		{ids: []string{"b/c"}, atespaces: []string{"a"}},
		{ids: []string{"c"}, atespaces: []string{"a/b"}},
		{ids: []string{".."}},
		{ids: []string{"e1"}, atespaces: []string{".."}},
		{ids: []string{"E1"}},
		{ids: []string{"e1"}, atespaces: []string{"Team"}},
		{ids: []string{"e\x001"}},
		{ids: []string{"e1"}, atespaces: []string{"a\x00"}},
		{ids: []string{strings.Repeat("a", 64)}},
		{ids: []string{"e1"}, atespaces: []string{strings.Repeat("a", 64)}},
		{ids: []string{"-e1"}},
		{ids: []string{"e1"}, atespaces: []string{"a-"}},
		{},
		{ids: []string{""}},
		{ids: []string{"e1", "e2"}},
		{ids: []string{"e1", "e1"}},
		{ids: []string{"e1"}, atespaces: []string{"a", "b"}},
		{ids: []string{"e1"}, atespaces: []string{"", "a"}},
		{ids: []string{"a..b"}},
		{ids: []string{"e1"}, atespaces: []string{"a.b"}},
		{ids: []string{" e1"}},
		{ids: []string{"e1\n"}},
		{ids: []string{"e1"}, atespaces: []string{"team a"}},
		{ids: []string{"é"}},
		{ids: []string{"\u212a"}}, // Kelvin sign, which case-folds to k
		{ids: []string{"e1"}, atespaces: []string{"ſ"}},
	}
	t.Run("examples", func(t *testing.T) {
		for _, v := range variants {
			for _, c := range examples {
				if _, err := ae47Check(v, methods, c); err != nil {
					t.Errorf("%s: %v", v.name, err)
				}
			}
		}
	})

	label := rapid.StringMatching(`[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?`)
	value := rapid.OneOf(
		label, label, label, label,
		// Short strings with '/', '.', uppercase, NUL, '-', whitespace and
		// non-ASCII letters (U+212A, the Kelvin sign, case-folds to k).
		rapid.StringOfN(rapid.RuneFrom([]rune("ab0-./AZ\x00 \t\néK\u212aſ")), 0, 12, -1),
		// Lengths around the 63-byte bound.
		rapid.StringOfN(rapid.RuneFrom([]rune("a0-")), 60, 70, -1),
		// Two labels joined with '/' or "..".
		rapid.Custom(func(t *rapid.T) string {
			return label.Draw(t, "l") + rapid.SampledFrom([]string{"/", "..", "/../"}).Draw(t, "sep") + label.Draw(t, "r")
		}),
		// A label with whitespace around it.
		rapid.Custom(func(t *rapid.T) string {
			pad := rapid.SampledFrom([]string{"", " ", "\t", "\n"})
			return pad.Draw(t, "before") + label.Draw(t, "l") + pad.Draw(t, "after")
		}),
		rapid.Map(label, strings.ToUpper),
		rapid.Just(""),
	)
	count := rapid.SampledFrom([]int{0, 1, 1, 1, 1, 1, 1, 2})
	values := func(t *rapid.T, name string) []string {
		n := count.Draw(t, name+"-count")
		vs := make([]string, n)
		for i := range vs {
			vs[i] = value.Draw(t, fmt.Sprintf("%s-%d", name, i))
		}
		return vs
	}
	// reach counts the generated cases by the classes they hit.
	var mu sync.Mutex
	reach := map[string]int{}
	note := func(variant string, c ae47Case, valid bool) {
		mu.Lock()
		defer mu.Unlock()
		reach[fmt.Sprintf("valid=%v", valid)]++
		reach[fmt.Sprintf("variant %s valid=%v", variant, valid)]++
		for _, f := range []struct {
			name string
			vs   []string
		}{{"id", c.ids}, {"atespace", c.atespaces}} {
			reach[fmt.Sprintf("%s values=%d", f.name, len(f.vs))]++
			for _, v := range f.vs {
				for class, hit := range map[string]bool{
					"/":          strings.Contains(v, "/"),
					"..":         strings.Contains(v, ".."),
					"uppercase":  strings.ToLower(v) != v,
					"NUL":        strings.Contains(v, "\x00"),
					"64+ bytes":  len(v) > 63,
					"empty":      v == "",
					"whitespace": strings.ContainsAny(v, " \t\n"),
					"non-ASCII":  strings.ContainsFunc(v, func(r rune) bool { return r > 0x7f }),
				} {
					if hit {
						reach[f.name+" "+class]++
					}
				}
			}
		}
	}
	t.Run("rapid", rapid.MakeCheck(func(rt *rapid.T) {
		v := rapid.SampledFrom(variants).Draw(rt, "variant")
		c := ae47Case{ids: values(rt, "id"), atespaces: values(rt, "atespace")}
		ok, err := ae47Check(v, methods, c)
		if err != nil {
			rt.Fatalf("%s: %v", v.name, err)
		}
		note(v.name, c, ok)
	}))
	keys := slices.Sorted(maps.Keys(reach))
	for _, k := range keys {
		t.Logf("reach: %s: %d", k, reach[k])
	}
}

// TestAE47GuestRoutingIDsOnTheWire checks AE-47 with x-env-id and
// x-env-atespace sent as real gRPC metadata, without ae47Inject replacing
// them: the collision pair and repeated headers get InvalidArgument and no
// router request, and a valid pair reaches the router as <atespace>/<id>.
func TestAE47GuestRoutingIDsOnTheWire(t *testing.T) {
	router := &ae47Router{}
	conn := ae47Server(t, ae47Opts{routerAddr: router.serve(t)})
	call := func(pairs ...string) (error, [][]string) {
		router.take()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		ctx = metadata.AppendToOutgoingContext(ctx, pairs...)
		_, err := ateenvv1alpha.NewProcessServiceClient(conn).GetProcess(ctx, &ateenvv1alpha.GetProcessRequest{ProcessId: "p"})
		got, _ := router.take()
		return err, got
	}
	for _, pairs := range [][]string{
		{"x-env-id", "b/c", "x-env-atespace", "a"},
		{"x-env-id", "c", "x-env-atespace", "a/b"},
		{"x-env-id", "E1"},
		{"x-env-id", "e1", "x-env-id", "e2"},
		{"x-env-id", "e1", "x-env-atespace", "a", "x-env-atespace", "b"},
	} {
		if err, got := call(pairs...); status.Code(err) != codes.InvalidArgument || len(got) != 0 {
			t.Errorf("metadata %q: err = %v, router requests %q; want InvalidArgument and none", pairs, err, got)
		}
	}
	err, got := call("x-env-id", "e1", "x-env-atespace", "team-a")
	if status.Code(err) != codes.NotFound || len(got) == 0 {
		t.Fatalf("valid metadata: err = %v, router requests %q; want the router's NotFound", err, got)
	}
	for i, actors := range got {
		if len(actors) != 1 || actors[0] != "team-a/e1" {
			t.Errorf("valid metadata: router request %d has %s %q, want [\"team-a/e1\"]", i, ate.TargetActorHeader, actors)
		}
	}
}
