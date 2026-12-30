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

package mcp_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	"github.com/agent-substrate/env/internal/internaltest/fakerouter"
	internalmcp "github.com/agent-substrate/env/internal/mcp"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"google.golang.org/grpc"
	"pgregory.net/rapid"
)

const (
	ae48ReadFile     = "/ateenv.v1alpha.FileSystemService/ReadFile"
	ae48StartProcess = "/ateenv.v1alpha.ProcessService/StartProcess"
)

var (
	ae48Atespaces = []string{"team-a", "team-b"}
	ae48IDs       = []string{"web-0", "web-1", "web-2"}
)

// ae48Guest is one incarnation of an environment's guest. It answers
// read_file and shell with its name, so a reply names the guest that served
// it.
type ae48Guest struct {
	ateenvv1alpha.UnimplementedFileSystemServiceServer
	ateenvv1alpha.UnimplementedProcessServiceServer
	name  string
	count func()
}

func (g *ae48Guest) ReadFile(_ *ateenvv1alpha.ReadFileRequest, s grpc.ServerStreamingServer[ateenvv1alpha.ReadFileResponse]) error {
	g.count()
	return s.Send(&ateenvv1alpha.ReadFileResponse{Chunk: []byte(g.name)})
}

func (g *ae48Guest) StartProcess(context.Context, *ateenvv1alpha.StartProcessRequest) (*ateenvv1alpha.Process, error) {
	g.count()
	return &ateenvv1alpha.Process{ProcessId: "p1"}, nil
}

func (g *ae48Guest) StreamProcessOutput(_ *ateenvv1alpha.StreamProcessOutputRequest, s grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error {
	if err := s.Send(&ateenvv1alpha.ProcessOutput{Output: &ateenvv1alpha.ProcessOutput_Stdout{Stdout: []byte(g.name)}}); err != nil {
		return err
	}
	return s.Send(&ateenvv1alpha.ProcessOutput{Output: &ateenvv1alpha.ProcessOutput_Exit{Exit: &ateenvv1alpha.Process{ProcessId: "p1"}}})
}

// ae48Env is ate-env-api's MCP handler on a real ate.Client, in front of
// fakecontrol and fakerouter. The router hands each request to the guest of
// the environment that its ate-target-actor names, and answers 404 when that
// environment does not exist, as atenet does.
type ae48Env struct {
	control *fakecontrol.Server
	router  *fakerouter.Router
	client  *ate.Client // the replica that serves MCP
	other   *ate.Client // another replica, which deletes too
	mux     *http.ServeMux
	stop    []func()

	mu     sync.Mutex
	guests map[string]http.Handler // by "<atespace>/<id>"
	served map[string]int          // guest calls, by "<atespace>/<id>"
	gen    int
}

func newAE48Env(tb testing.TB) *ae48Env {
	e := &ae48Env{
		control: fakecontrol.New(),
		router:  fakerouter.New(),
		guests:  make(map[string]http.Handler),
		served:  make(map[string]int),
	}
	controlAddr, stopControl, err := e.control.Serve()
	if err != nil {
		tb.Fatal(err)
	}
	routerAddr, stopRouter := e.router.Serve()
	e.stop = append(e.stop, stopControl, stopRouter)
	for _, c := range []**ate.Client{&e.client, &e.other} {
		*c, err = ate.New(ate.Options{ControlAddr: controlAddr, RouterAddr: routerAddr, SkipVerify: true})
		if err != nil {
			e.close()
			tb.Fatal(err)
		}
		cl := *c
		e.stop = append(e.stop, func() { cl.Close() })
	}
	for _, id := range ae48IDs {
		e.router.Register(id, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			key := r.Header.Get(ate.TargetActorHeader)
			e.mu.Lock()
			h := e.guests[key]
			e.mu.Unlock()
			if h == nil {
				http.Error(w, "actor "+key+" not found", http.StatusNotFound)
				return
			}
			h.ServeHTTP(w, r)
		}))
	}
	e.mux = http.NewServeMux()
	e.mux.Handle("/v1alpha/envs/{id}/mcp", internalmcp.NewHandler(e.client))
	return e
}

func (e *ae48Env) close() {
	for i := len(e.stop) - 1; i >= 0; i-- {
		e.stop[i]()
	}
}

// create creates the environment and starts a new guest for it. It returns
// the actor's uid and the guest's name.
func (e *ae48Env) create(ctx context.Context, atespace, id string) (uid, name string, err error) {
	actor, err := e.client.Create(ctx, ate.CreateOptions{ID: id, Template: "default-template", Atespace: atespace})
	if err != nil {
		return "", "", err
	}
	key := atespace + "/" + id
	e.mu.Lock()
	defer e.mu.Unlock()
	e.gen++
	name = fmt.Sprintf("%s#%d", key, e.gen)
	gs := grpc.NewServer()
	g := &ae48Guest{name: name, count: func() {
		e.mu.Lock()
		e.served[key]++
		e.mu.Unlock()
	}}
	ateenvv1alpha.RegisterFileSystemServiceServer(gs, g)
	ateenvv1alpha.RegisterProcessServiceServer(gs, g)
	e.guests[key] = gs
	return actor.GetMetadata().GetUid(), name, nil
}

// forget removes the guest of a deleted environment from the router.
func (e *ae48Env) forget(atespace, id string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.guests, atespace+"/"+id)
}

func (e *ae48Env) servedCounts() map[string]int {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make(map[string]int, len(e.served))
	for k, v := range e.served {
		out[k] = v
	}
	return out
}

// call posts one MCP tools/call for tool ("read_file" or "shell") to the
// environment and returns the result's text and isError.
func (e *ae48Env) call(atespace, id, tool string) (text string, isError bool, err error) {
	args := `{"path":"/etc/hosts"}`
	if tool == "shell" {
		args = `{"command":"true"}`
	}
	body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":%q,"arguments":%s}}`, tool, args)
	req := httptest.NewRequest(http.MethodPost, "/v1alpha/envs/"+id+"/mcp?atespace="+atespace, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	rec := httptest.NewRecorder()
	e.mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		return "", false, fmt.Errorf("status %d: %s", rec.Code, rec.Body.String())
	}
	var resp struct {
		Result struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
			IsError bool `json:"isError"`
		} `json:"result"`
		Error *json.RawMessage `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		return "", false, fmt.Errorf("decoding %q: %w", rec.Body.String(), err)
	}
	if resp.Error != nil {
		return "", false, fmt.Errorf("JSON-RPC error: %s", *resp.Error)
	}
	for _, c := range resp.Result.Content {
		text += c.Text
	}
	return text, resp.Result.IsError, nil
}

// ae48Machine checks AE-48. The model is the set of live environments, with
// the uid and guest name of each.
type ae48Machine struct {
	e           *ae48Env
	live        map[string]ae48Live // by "<atespace>/<id>"
	lastDeleted string
}

type ae48Live struct {
	uid, name string
}

func ae48Key(atespace, id string) string { return atespace + "/" + id }

func ae48AllKeys() []string {
	var keys []string
	for _, as := range ae48Atespaces {
		for _, id := range ae48IDs {
			keys = append(keys, ae48Key(as, id))
		}
	}
	return keys
}

func (m *ae48Machine) keys(live bool) []string {
	var out []string
	for _, k := range ae48AllKeys() {
		if _, ok := m.live[k]; ok == live {
			out = append(out, k)
		}
	}
	return out
}

func (m *ae48Machine) create(rt *rapid.T, key string) {
	atespace, id, _ := strings.Cut(key, "/")
	uid, name, err := m.e.create(context.Background(), atespace, id)
	if err != nil {
		rt.Fatalf("Create %s: %v", key, err)
	}
	m.live[key] = ae48Live{uid: uid, name: name}
}

// del deletes the live environment key the way how says: "caller" is
// DeleteEnvironment (Client.Delete), "uid" is the TTL sweep and the
// rollbacks (Client.DeleteWithUID), and "replica" is a delete by another
// ate-env-api replica.
func (m *ae48Machine) del(rt *rapid.T, key, how string) {
	atespace, id, _ := strings.Cut(key, "/")
	ctx := context.Background()
	var err error
	switch how {
	case "caller":
		err = m.e.client.Delete(ctx, atespace, id)
	case "uid":
		err = m.e.client.DeleteWithUID(ctx, atespace, id, m.live[key].uid)
	case "replica":
		err = m.e.other.Delete(ctx, atespace, id)
	}
	if err != nil {
		rt.Fatalf("Delete(%s) %s: %v", how, key, err)
	}
	m.e.forget(atespace, id)
	delete(m.live, key)
	m.lastDeleted = key
}

// Create creates an environment that does not exist, most often the one
// deleted last.
func (m *ae48Machine) Create(rt *rapid.T) {
	keys := m.keys(false)
	if len(keys) == 0 {
		rt.Skip("all environments exist")
	}
	key := rapid.SampledFrom(keys).Draw(rt, "key")
	if _, ok := m.live[m.lastDeleted]; m.lastDeleted != "" && !ok && rapid.Bool().Draw(rt, "recreateLast") {
		key = m.lastDeleted
	}
	m.create(rt, key)
}

// Delete deletes a live environment.
func (m *ae48Machine) Delete(rt *rapid.T) {
	keys := m.keys(true)
	if len(keys) == 0 {
		rt.Skip("no environment exists")
	}
	key := rapid.SampledFrom(keys).Draw(rt, "key")
	m.del(rt, key, rapid.SampledFrom([]string{"caller", "uid", "replica"}).Draw(rt, "how"))
}

// Recreate deletes a live environment and creates it again at once.
func (m *ae48Machine) Recreate(rt *rapid.T) {
	keys := m.keys(true)
	if len(keys) == 0 {
		rt.Skip("no environment exists")
	}
	key := rapid.SampledFrom(keys).Draw(rt, "key")
	m.del(rt, key, rapid.SampledFrom([]string{"caller", "uid", "replica"}).Draw(rt, "how"))
	m.create(rt, key)
}

// Call makes an MCP tool call, most often on a live environment. Each call
// reaches the router once. A call on a live environment reaches its current
// guest once, and no other guest. A call on one that does not exist gets the
// router's not found as a tool error and reaches no guest.
func (m *ae48Machine) Call(rt *rapid.T) {
	keys := ae48AllKeys()
	if live := m.keys(true); len(live) > 0 && rapid.Bool().Draw(rt, "pickLive") {
		keys = live
	}
	key := rapid.SampledFrom(keys).Draw(rt, "key")
	tool := rapid.SampledFrom([]string{"read_file", "shell"}).Draw(rt, "tool")
	path := ae48ReadFile
	if tool == "shell" {
		path = ae48StartProcess
	}
	atespace, id, _ := strings.Cut(key, "/")

	before := m.e.servedCounts()
	_, routedBefore := m.e.router.GuestRequests(path)
	text, isError, err := m.e.call(atespace, id, tool)
	if err != nil {
		rt.Fatalf("%s on %s: %v", tool, key, err)
	}
	after := m.e.servedCounts()
	_, routedAfter := m.e.router.GuestRequests(path)

	l, ok := m.live[key]
	want := map[string]int{}
	for k, v := range before {
		want[k] = v
	}
	if ok {
		if isError || text != l.name {
			rt.Fatalf("%s on live %s = (%q, isError %t), want (%q, false)", tool, key, text, isError, l.name)
		}
		want[key]++
	} else if !isError || strings.Contains(text, "Canceled") {
		rt.Fatalf("%s on deleted %s = (%q, isError %t), want the router's not found", tool, key, text, isError)
	}
	// Either way the call reaches the router once.
	if routedAfter != routedBefore+1 {
		rt.Fatalf("%s on %s: router got %d requests for %s, want 1", tool, key, routedAfter-routedBefore, path)
	}
	for _, k := range ae48AllKeys() {
		if after[k] != want[k] {
			rt.Fatalf("%s on %s: guest %s served %d calls, want %d", tool, key, k, after[k]-before[k], want[k]-before[k])
		}
	}
}

// Check compares the control plane with the model.
func (m *ae48Machine) Check(rt *rapid.T) {
	if got := m.e.control.ActorCount(); got != len(m.live) {
		rt.Fatalf("control plane has %d actors, model %d", got, len(m.live))
	}
}

// ae48WaitNoOpenStreams fails unless every guest request the router forwarded
// has ended within a second.
func ae48WaitNoOpenStreams(tb testing.TB, fail func(string, ...any), r *fakerouter.Router) {
	tb.Helper()
	deadline := time.Now().Add(time.Second)
	for {
		openRead, _ := r.GuestRequests(ae48ReadFile)
		openStart, _ := r.GuestRequests(ae48StartProcess)
		openOut, _ := r.GuestRequests("/ateenv.v1alpha.ProcessService/StreamProcessOutput")
		if openRead+openStart+openOut == 0 {
			return
		}
		if time.Now().After(deadline) {
			fail("router has guest requests open: ReadFile %d, StartProcess %d, StreamProcessOutput %d", openRead, openStart, openOut)
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestAE48MCPSurvivesDeleteAndRecreate checks AE-48: for any sequence of
// creates, deletes (by a caller, with a uid as the TTL sweep and rollbacks
// do, or by another replica) and MCP tool calls over 2 atespaces x 3 ids,
// each tool call on an environment that exists reaches its current guest,
// and a call on one that does not is a tool error.
func TestAE48MCPSurvivesDeleteAndRecreate(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		m := &ae48Machine{e: newAE48Env(t), live: make(map[string]ae48Live)}
		defer m.e.close()
		rt.Repeat(rapid.StateMachineActions(m))
		ae48WaitNoOpenStreams(t, rt.Fatalf, m.e.router)
	})
}

// TestAE48MCPCallAfterDeleteAndRecreate pins the counterexample of AE-48:
// one call caches the guest connection, the delete closes it, and the call
// on the new environment of the same name failed with "Canceled: grpc: the
// client connection is closing".
func TestAE48MCPCallAfterDeleteAndRecreate(t *testing.T) {
	e := newAE48Env(t)
	defer e.close()
	ctx := t.Context()

	if _, _, err := e.create(ctx, "team-a", "web-0"); err != nil {
		t.Fatal(err)
	}
	if _, isError, err := e.call("team-a", "web-0", "read_file"); err != nil || isError {
		t.Fatalf("first call: isError %t, err %v", isError, err)
	}
	if err := e.client.Delete(ctx, "team-a", "web-0"); err != nil {
		t.Fatal(err)
	}
	e.forget("team-a", "web-0")
	_, name, err := e.create(ctx, "team-a", "web-0")
	if err != nil {
		t.Fatal(err)
	}
	text, isError, err := e.call("team-a", "web-0", "read_file")
	if err != nil || isError || text != name {
		t.Fatalf("call after recreate = (%q, isError %t, err %v), want (%q, false, nil)", text, isError, err, name)
	}
	ae48WaitNoOpenStreams(t, t.Fatalf, e.router)
}
