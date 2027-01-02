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
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/gke-labs/env-rl/guest"
	ateenvv1alpha "github.com/gke-labs/env-rl/proto/ateenv/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type proxyMode int

const (
	proxyForward proxyMode = iota // forward a new connection to the router
	proxyRefuse                   // close a new connection at once
	proxyHold                     // accept a new connection and never answer
)

// routerProxy is a TCP proxy before the fake router. It stands in for the
// router Service: it can cut one connection and choose what a new one gets.
type routerProxy struct {
	lis    net.Listener
	target string

	mu    sync.Mutex
	mode  proxyMode
	conns map[net.Conn]bool // client connections, true when forwarded
}

func newRouterProxy(t *testing.T, target string) *routerProxy {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &routerProxy{lis: lis, target: target, conns: make(map[net.Conn]bool)}
	go func() {
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			go p.serve(c)
		}
	}()
	t.Cleanup(func() {
		lis.Close()
		p.mu.Lock()
		defer p.mu.Unlock()
		for c := range p.conns {
			c.Close()
		}
	})
	return p
}

func (p *routerProxy) serve(c net.Conn) {
	defer c.Close()
	p.mu.Lock()
	mode := p.mode
	if mode != proxyRefuse {
		p.conns[c] = mode == proxyForward
	}
	p.mu.Unlock()
	switch mode {
	case proxyRefuse:
		return
	case proxyHold:
		_, _ = io.Copy(io.Discard, c)
		return
	}
	up, err := net.Dial("tcp", p.target)
	if err != nil {
		return
	}
	defer up.Close()
	go func() {
		_, _ = io.Copy(up, c)
		up.Close()
	}()
	_, _ = io.Copy(c, up)
}

func (p *routerProxy) setMode(m proxyMode) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.mode = m
}

// cut closes n forwarded connections, or all of them when n is negative.
func (p *routerProxy) cut(n int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for c, forwarded := range p.conns {
		if n == 0 {
			return
		}
		if forwarded {
			c.Close()
			delete(p.conns, c)
			n--
		}
	}
}

func stateCount(conns []*grpc.ClientConn, want connectivity.State) int {
	n := 0
	for _, c := range conns {
		if c.GetState() == want {
			n++
		}
	}
	return n
}

// waitStates waits until n connections are in state want.
func waitStates(t *testing.T, conns []*grpc.ClientConn, want connectivity.State, n int) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for stateCount(conns, want) != n {
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d pooled connections are %v after 30s, want %d", stateCount(conns, want), len(conns), want, n)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// pickCounts picks a pooled connection n times and counts the picks of each.
func pickCounts(t *testing.T, te *testEnv, n int) map[*grpc.ClientConn]int {
	t.Helper()
	picks := make(map[*grpc.ClientConn]int)
	for range n {
		c, err := te.srv.PickPooledRouterConn()
		if err != nil {
			t.Fatalf("PickPooledRouterConn: %v", err)
		}
		picks[c]++
	}
	return picks
}

// newPoolProxyEnv returns a server with a pool of 4 connections that reach
// the fake router through a routerProxy, a running environment, and the
// context of its guest calls. Four sequential calls have warmed the pool:
// each took a connection that no call had used.
func newPoolProxyEnv(t *testing.T) (*testEnv, *routerProxy, context.Context, []*grpc.ClientConn) {
	t.Helper()
	te := newFullTestEnv(t)
	te.srv.RouterPoolSize = 4
	proxy := newRouterProxy(t, te.srv.RouterAddr())
	te.srv.SetRouterAddr(proxy.lis.Addr().String())

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "pool-state"}); err != nil {
		t.Fatalf("CreateEnvironment: %v", err)
	}
	guestSvc, cleanup, err := guest.NewServer(guest.Config{Workspace: t.TempDir(), EnableProcess: true})
	if err != nil {
		t.Fatalf("guest.NewServer: %v", err)
	}
	t.Cleanup(cleanup)
	te.router.Register("pool-state", guestSvc)
	envCtx := metadata.AppendToOutgoingContext(ctx, "x-env-id", "pool-state", "x-env-atespace", "ate-env")
	for i := range 4 {
		if err := callGuest(envCtx, te, 30*time.Second); err != nil {
			t.Fatalf("warm call %d: %v", i, err)
		}
	}
	conns := te.srv.RouterConns()
	if got := te.router.AcceptedConns(); got != 4 || stateCount(conns, connectivity.Ready) != 4 {
		t.Fatalf("4 calls opened %d connections, %d Ready, want 4 and 4", got, stateCount(conns, connectivity.Ready))
	}
	return te, proxy, envCtx, conns
}

// callGuest sends one guest call with the deadline timeout. The guest answers
// NotFound, because it has no such process.
func callGuest(ctx context.Context, te *testEnv, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	_, err := te.procClient.GetProcess(ctx, &ateenvv1alpha.GetProcessRequest{ProcessId: "no-such-process"})
	if status.Code(err) == codes.NotFound {
		return nil
	}
	return err
}

// TestPooledRouterSkipsFailedConnection checks WF-9: while one pooled
// connection cannot reconnect, guest calls and ProbeEnvironment use the
// others, and the failed one reconnects without a call.
func TestPooledRouterSkipsFailedConnection(t *testing.T) {
	te, proxy, envCtx, conns := newPoolProxyEnv(t)
	proxy.setMode(proxyRefuse)
	proxy.cut(1)
	waitStates(t, conns, connectivity.TransientFailure, 1)

	// Each loop goes through the whole rotation.
	for i := range 4 {
		if err := callGuest(envCtx, te, 2*time.Second); err != nil {
			t.Errorf("guest call %d with one failed connection: %v", i, err)
		}
	}
	for i := range 4 {
		probe, err := te.envClient.ProbeEnvironment(envCtx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "pool-state"})
		if err != nil || probe.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE {
			t.Errorf("probe %d with one failed connection = %v, %v, want REACHABLE", i, probe.GetGuest(), err)
		}
	}
	if got := stateCount(conns, connectivity.TransientFailure); got != 1 {
		t.Fatalf("%d connections in TransientFailure after the calls, want 1", got)
	}

	proxy.setMode(proxyForward)
	waitStates(t, conns, connectivity.Ready, 4)
	for c, n := range pickCounts(t, te, 8) {
		if n != 2 {
			t.Errorf("connection %p picked %d of 8 times after the recovery, want 2", c, n)
		}
	}
}

// TestPooledRouterAllConnectionsFailed checks WF-9: with no usable
// connection the picks keep the rotation, and a guest call waits for the
// router and succeeds when it is back.
func TestPooledRouterAllConnectionsFailed(t *testing.T) {
	te, proxy, envCtx, conns := newPoolProxyEnv(t)
	proxy.setMode(proxyRefuse)
	proxy.cut(-1)
	waitStates(t, conns, connectivity.TransientFailure, 4)
	picks := pickCounts(t, te, 8)
	for i, c := range conns {
		if picks[c] != 2 {
			t.Errorf("failed connection %d picked %d of 8 times, want 2", i, picks[c])
		}
	}

	done := make(chan error, 1)
	go func() { done <- callGuest(envCtx, te, time.Minute) }()
	select {
	case err := <-done:
		t.Fatalf("guest call with no usable connection returned %v, want a wait", err)
	case <-time.After(200 * time.Millisecond):
	}
	proxy.setMode(proxyForward)
	if err := <-done; err != nil {
		t.Fatalf("guest call after the router is back: %v", err)
	}
}

// TestPooledRouterPrefersReadyOverConnecting checks WF-9: a connection whose
// handshake is not complete gets no call while another is Ready, and gets the
// calls when all the others failed.
func TestPooledRouterPrefersReadyOverConnecting(t *testing.T) {
	te, proxy, _, conns := newPoolProxyEnv(t)
	proxy.setMode(proxyRefuse)
	proxy.cut(2)
	waitStates(t, conns, connectivity.TransientFailure, 2)
	proxy.setMode(proxyHold)
	proxy.cut(1)
	waitStates(t, conns, connectivity.Connecting, 1)
	for c := range pickCounts(t, te, 8) {
		if got := c.GetState(); got != connectivity.Ready {
			t.Errorf("picked a connection in %v while one is Ready", got)
		}
	}

	proxy.setMode(proxyRefuse)
	proxy.cut(1)
	waitStates(t, conns, connectivity.TransientFailure, 3)
	for c := range pickCounts(t, te, 8) {
		if got := c.GetState(); got != connectivity.Connecting {
			t.Errorf("picked a connection in %v while one is Connecting and none is Ready", got)
		}
	}
}
