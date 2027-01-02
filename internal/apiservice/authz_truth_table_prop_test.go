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
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gke-labs/env-rl/internal/internaltest/fakecontrol"
	"github.com/gke-labs/env-rl/internal/internaltest/fakerouter"
	ateenvv1alpha "github.com/gke-labs/env-rl/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"pgregory.net/rapid"
)

// ca79Set is a set of principals of a ca79Universe, by index.
type ca79Set uint32

// ca79Universe holds the principals and atespaces of CA-79 and CA-80.
type ca79Universe struct {
	principals []string
	// prefixes are the prefix members a policy can use, each with the
	// principals it matches. The sets are written by hand from the CA-7
	// rule (the principal starts with the member without its "*"), so the
	// test does not compute matches with the code under test.
	prefixes []ca79Prefix
	// decoys are members that match no principal of the universe.
	decoys []string
	// atespaces are the atespaces a policy names. other is one it never
	// names, which only a "*" binding reaches.
	atespaces []string
	other     string
}

type ca79Prefix struct {
	member string
	covers ca79Set
}

func newCA79Universe() ca79Universe {
	const (
		static = iota
		alice
		alicex
		anonymous
		mtlsX
		mtlsXY
		mtlsAB
		mtlsTDB
		oidcA
		oidcAdmin
		oidcQ
	)
	set := func(is ...int) ca79Set {
		var s ca79Set
		for _, i := range is {
			s |= 1 << i
		}
		return s
	}
	return ca79Universe{
		principals: []string{
			static:    PrincipalStaticToken,
			alice:     "token:alice",
			alicex:    "token:alicex",
			anonymous: PrincipalAnonymous,
			mtlsX:     "mtls:spiffe://td/ns/a/sa/x",
			mtlsXY:    "mtls:spiffe://td/ns/a/sa/xy",
			mtlsAB:    "mtls:spiffe://td/ns/ab/sa/x",
			mtlsTDB:   "mtls:spiffe://tdb/ns/a/sa/x",
			oidcA:     "oidc:p:team-a:x",
			oidcAdmin: "oidc:p:team-admin",
			oidcQ:     "oidc:q:team-a:x",
		},
		prefixes: []ca79Prefix{
			{"mtls:spiffe://td/*", set(mtlsX, mtlsXY, mtlsAB)},
			{"mtls:spiffe://td/ns/*", set(mtlsX, mtlsXY, mtlsAB)},
			{"mtls:spiffe://td/ns/a/*", set(mtlsX, mtlsXY)},
			{"mtls:spiffe://td/ns/a/sa/*", set(mtlsX, mtlsXY)},
			{"mtls:spiffe://tdb/*", set(mtlsTDB)},
			{"oidc:p:*", set(oidcA, oidcAdmin)},
			{"oidc:p:team-a:*", set(oidcA)},
			{"oidc:q:*", set(oidcQ)},
		},
		decoys:    []string{"token:bob", "mtls:spiffe://td/ns/b/*", "mtls:spiffe://other/ns/a/sa/x", "oidc:z:*", "oidc:p:team-b:*"},
		atespaces: []string{DefaultAtespace, "team-a", "team-b"},
		other:     "team-c",
	}
}

// ca79Table is the relation a policy must encode: every[p] lets principal p
// use every atespace, in[p][i] lets it use u.atespaces[i].
type ca79Table struct {
	u     ca79Universe
	every []bool
	in    [][]bool
}

func (tt *ca79Table) allows(p int, atespace string) bool {
	if tt.every[p] {
		return true
	}
	i := slices.Index(tt.u.atespaces, atespace)
	return i >= 0 && tt.in[p][i]
}

// named reports whether some binding names p: GetServerInfo and
// ListPlacementDomains without a template or atespace (CA-30).
func (tt *ca79Table) named(p int) bool {
	return tt.every[p] || slices.Contains(tt.in[p], true)
}

func drawCA79Table(t *rapid.T, u ca79Universe) *ca79Table {
	tt := &ca79Table{u: u, every: make([]bool, len(u.principals)), in: make([][]bool, len(u.principals))}
	for p, name := range u.principals {
		// A principal may use every atespace (1 in 10), no atespace (2 in
		// 10, so CA-30 calls are denied too), or each atespace with
		// probability 1/2.
		row := rapid.IntRange(0, 9).Draw(t, "row "+name)
		tt.every[p] = row == 0
		tt.in[p] = make([]bool, len(u.atespaces))
		for i, a := range u.atespaces {
			tt.in[p][i] = tt.every[p] || (row > 2 && rapid.Bool().Draw(t, name+" in "+a))
		}
	}
	return tt
}

type ca79Binding struct {
	members, atespaces []string
}

// covers returns the principals that members match, from the universe's
// hand-written sets.
func (u ca79Universe) covers(members []string) ca79Set {
	var s ca79Set
	for _, m := range members {
		if i := slices.Index(u.principals, m); i >= 0 {
			s |= 1 << i
		}
		for _, p := range u.prefixes {
			if p.member == m {
				s |= p.covers
			}
		}
	}
	return s
}

// pickMembers draws members that match every principal of must and none
// outside may: prefix members whose set is inside may, then the exact
// principals they leave.
func (u ca79Universe) pickMembers(t *rapid.T, label string, must, may ca79Set) []string {
	var members []string
	rem := must
	for _, p := range rapid.Permutation(u.prefixes).Draw(t, label+" prefix order") {
		if p.covers&^may == 0 && p.covers&rem != 0 && rapid.Bool().Draw(t, label+" use "+p.member) {
			members = append(members, p.member)
			rem &^= p.covers
		}
	}
	for i, name := range u.principals {
		if rem&(1<<i) != 0 {
			members = append(members, name)
		}
	}
	return members
}

// synthesizeCA79Policy encodes tt as bindings: a "*" binding for the
// principals that may use every atespace, bindings shared by several
// atespaces, one or two bindings per atespace for the rest, and decoy
// bindings whose members match no principal of the universe.
func synthesizeCA79Policy(t *rapid.T, tt *ca79Table) []ca79Binding {
	u := tt.u
	var every ca79Set
	for p := range u.principals {
		if tt.every[p] {
			every |= 1 << p
		}
	}
	allowed := make([]ca79Set, len(u.atespaces))
	for i := range u.atespaces {
		for p := range u.principals {
			if tt.in[p][i] {
				allowed[i] |= 1 << p
			}
		}
	}
	remaining := slices.Clone(allowed)
	var out []ca79Binding
	subset := func(label string, from []string) []string {
		var s []string
		for _, a := range from {
			if rapid.Bool().Draw(t, label+" "+a) {
				s = append(s, a)
			}
		}
		return s
	}
	if every != 0 {
		members := u.pickMembers(t, "every", every, every)
		out = append(out, ca79Binding{members, append([]string{"*"}, subset("every also", u.atespaces)...)})
		for i := range remaining {
			remaining[i] &^= every
		}
	}
	for k := range rapid.IntRange(0, 2).Draw(t, "shared bindings") {
		label := fmt.Sprintf("shared %d", k)
		var spaces []string
		shared := ^ca79Set(0)
		for i, a := range u.atespaces {
			if rapid.Bool().Draw(t, label+" "+a) {
				spaces = append(spaces, a)
				shared &= allowed[i]
			}
		}
		if len(spaces) < 2 {
			continue
		}
		var must ca79Set
		for p, name := range u.principals {
			if shared&(1<<p) != 0 && rapid.Bool().Draw(t, label+" must "+name) {
				must |= 1 << p
			}
		}
		if must == 0 {
			continue
		}
		members := u.pickMembers(t, label, must, shared)
		out = append(out, ca79Binding{members, spaces})
		for i, a := range u.atespaces {
			if slices.Contains(spaces, a) {
				remaining[i] &^= u.covers(members)
			}
		}
	}
	for i, a := range u.atespaces {
		if remaining[i] == 0 {
			continue
		}
		members := u.pickMembers(t, a, remaining[i], allowed[i])
		if len(members) > 1 && rapid.Bool().Draw(t, a+" split") {
			cut := rapid.IntRange(1, len(members)-1).Draw(t, a+" cut")
			out = append(out, ca79Binding{members[:cut], []string{a}}, ca79Binding{members[cut:], []string{a}})
		} else {
			out = append(out, ca79Binding{members, []string{a}})
		}
	}
	decoySpaces := append(slices.Clone(u.atespaces), u.other, "*")
	for k := range rapid.IntRange(0, 2).Draw(t, "decoy bindings") {
		label := fmt.Sprintf("decoy %d", k)
		members := []string{rapid.SampledFrom(u.decoys).Draw(t, label+" member")}
		spaces := subset(label, decoySpaces)
		if len(spaces) == 0 {
			spaces = []string{u.other}
		}
		out = append(out, ca79Binding{members, spaces})
	}
	if len(out) == 0 {
		out = append(out, ca79Binding{[]string{u.decoys[0]}, []string{u.other}})
	}
	return out
}

// renderCA79Policy renders bindings as YAML (block or flow style) or JSON,
// with the bindings, members and atespaces in shuffled order.
func renderCA79Policy(t *rapid.T, bindings []ca79Binding) string {
	quoted := func(items []string) []string {
		out := make([]string, len(items))
		for i, s := range items {
			out[i] = strconv.Quote(s)
		}
		return out
	}
	style := rapid.SampledFrom([]string{"block", "flow", "json"}).Draw(t, "style")
	var b strings.Builder
	switch style {
	case "block":
		b.WriteString("bindings:\n")
	case "flow":
		b.WriteString("bindings: [")
	case "json":
		b.WriteString(`{"bindings": [`)
	}
	for i, bd := range rapid.Permutation(bindings).Draw(t, "binding order") {
		members := quoted(rapid.Permutation(bd.members).Draw(t, fmt.Sprintf("binding %d member order", i)))
		spaces := quoted(rapid.Permutation(bd.atespaces).Draw(t, fmt.Sprintf("binding %d atespace order", i)))
		keys := [][2]string{{"members", ""}, {"atespaces", ""}}
		if rapid.Bool().Draw(t, fmt.Sprintf("binding %d atespaces first", i)) {
			keys[0], keys[1] = keys[1], keys[0]
		}
		for k := range keys {
			if keys[k][0] == "members" {
				keys[k][1] = strings.Join(members, "\x00")
			} else {
				keys[k][1] = strings.Join(spaces, "\x00")
			}
		}
		switch style {
		case "block":
			for k, kv := range keys {
				lead := "    "
				if k == 0 {
					lead = "  - "
				}
				b.WriteString(lead + kv[0] + ":\n")
				for _, v := range strings.Split(kv[1], "\x00") {
					b.WriteString("      - " + v + "\n")
				}
			}
		default:
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString("{")
			for k, kv := range keys {
				if k > 0 {
					b.WriteString(", ")
				}
				key := kv[0]
				if style == "json" {
					key = strconv.Quote(key)
				}
				b.WriteString(key + ": [" + strings.ReplaceAll(kv[1], "\x00", ", ") + "]")
			}
			b.WriteString("}")
		}
	}
	switch style {
	case "flow":
		b.WriteString("]\n")
	case "json":
		b.WriteString("]}\n")
	}
	return b.String()
}

// ca79Kind is how a method's atespace is resolved, from the table of
// docs/plans/caller-auth/authorization.md and CA-29, CA-30.
type ca79Kind int

const (
	ca79Request   ca79Kind = iota // the request's atespace, else ate-env
	ca79Template                  // atespace, else template.atespace, else ate-env
	ca79Placement                 // ca79Template with a template or atespace, else none
	ca79None                      // no atespace: a principal some binding names
	ca79Guest                     // the first x-env-atespace, else ate-env
)

// ca79Req holds the drawn fields that a method's request is built from.
type ca79Req struct {
	atespace string
	template *ateenvv1alpha.Template
	id       string // an environment: e1 exists in each atespace, e2 in none
	snap     string // a snapshot: s1 exists in each atespace, s2 in none
	newID    string // an id no environment has
	newSnap  string // an id no snapshot has
	variant  int
	// egress adds an egress policy to CreateEnvironment, which then writes
	// the actor's policy and deletes the actor when that write fails.
	egress bool
}

type ca79Method struct {
	kind  ca79Kind
	build func(r ca79Req) proto.Message
}

const ca79Image = "example.com/img@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

// ca79Methods returns a request builder for each method that Register
// serves, keyed by full method name, with the kind of its atespace.
func ca79Methods() map[string]ca79Method {
	hour := durationpb.New(time.Hour)
	policy := func(on bool) *ateenvv1alpha.EgressPolicy {
		if !on {
			return nil
		}
		return &ateenvv1alpha.EgressPolicy{Rules: []*ateenvv1alpha.EgressRule{{Protocol: &ateenvv1alpha.EgressRule_Http{Http: &ateenvv1alpha.HttpRule{Hostnames: []string{"example.com"}}}}}}
	}
	envs := func(name string) string { return "/ateenv.v1alpha.EnvironmentService/" + name }
	proc := func(name string) string { return "/ateenv.v1alpha.ProcessService/" + name }
	fs := func(name string) string { return "/ateenv.v1alpha.FileSystemService/" + name }
	guest := func(m proto.Message) ca79Method {
		return ca79Method{ca79Guest, func(ca79Req) proto.Message { return m }}
	}
	return map[string]ca79Method{
		envs("CreateEnvironment"): {ca79Template, func(r ca79Req) proto.Message {
			switch r.variant {
			case 0:
				return &ateenvv1alpha.CreateEnvironmentRequest{Id: r.newID, Atespace: r.atespace, Template: r.template, EgressPolicy: policy(r.egress)}
			case 1:
				return &ateenvv1alpha.CreateEnvironmentRequest{Id: r.newID, Atespace: r.atespace, Template: r.template, RootfsImage: ca79Image, EgressPolicy: policy(r.egress)}
			default:
				return &ateenvv1alpha.CreateEnvironmentRequest{Id: r.newID, Atespace: r.atespace, SourceSnapshot: r.snap}
			}
		}},
		envs("GetEnvironment"): {ca79Request, func(r ca79Req) proto.Message {
			return &ateenvv1alpha.GetEnvironmentRequest{Id: r.id, Atespace: r.atespace}
		}},
		envs("ListEnvironments"): {ca79Request, func(r ca79Req) proto.Message {
			return &ateenvv1alpha.ListEnvironmentsRequest{Atespace: r.atespace}
		}},
		envs("SuspendEnvironment"): {ca79Request, func(r ca79Req) proto.Message {
			return &ateenvv1alpha.SuspendEnvironmentRequest{Id: r.id, Atespace: r.atespace}
		}},
		envs("DeleteEnvironment"): {ca79Request, func(r ca79Req) proto.Message {
			return &ateenvv1alpha.DeleteEnvironmentRequest{Id: r.id, Atespace: r.atespace}
		}},
		envs("SetEnvironmentTimeToLive"): {ca79Request, func(r ca79Req) proto.Message {
			return &ateenvv1alpha.SetEnvironmentTimeToLiveRequest{Id: r.id, Atespace: r.atespace, TimeToLive: hour}
		}},
		envs("ForkEnvironment"): {ca79Request, func(r ca79Req) proto.Message {
			switch r.variant {
			case 0:
				return &ateenvv1alpha.ForkEnvironmentRequest{Id: r.id, Atespace: r.atespace, Ids: []string{r.newID}}
			case 1:
				return &ateenvv1alpha.ForkEnvironmentRequest{SourceSnapshot: r.snap, Atespace: r.atespace, Ids: []string{r.newID}}
			default:
				return &ateenvv1alpha.ForkEnvironmentRequest{Id: r.id, Atespace: r.atespace, Ids: []string{r.newID}, SnapshotId: r.newSnap}
			}
		}},
		envs("CreateSnapshot"): {ca79Request, func(r ca79Req) proto.Message {
			return &ateenvv1alpha.CreateSnapshotRequest{Id: r.newSnap, Atespace: r.atespace, SourceEnvironmentId: r.id}
		}},
		envs("GetSnapshot"): {ca79Request, func(r ca79Req) proto.Message {
			return &ateenvv1alpha.GetSnapshotRequest{Id: r.snap, Atespace: r.atespace}
		}},
		envs("ListSnapshots"): {ca79Request, func(r ca79Req) proto.Message {
			return &ateenvv1alpha.ListSnapshotsRequest{Atespace: r.atespace}
		}},
		envs("DeleteSnapshot"): {ca79Request, func(r ca79Req) proto.Message {
			return &ateenvv1alpha.DeleteSnapshotRequest{Id: r.snap, Atespace: r.atespace}
		}},
		envs("SetSnapshotTimeToLive"): {ca79Request, func(r ca79Req) proto.Message {
			return &ateenvv1alpha.SetSnapshotTimeToLiveRequest{Id: r.snap, Atespace: r.atespace, TimeToLive: hour}
		}},
		envs("SetEnvironmentEgressPolicy"): {ca79Request, func(r ca79Req) proto.Message {
			return &ateenvv1alpha.SetEnvironmentEgressPolicyRequest{Id: r.id, Atespace: r.atespace, EgressPolicy: policy(true)}
		}},
		envs("GetEnvironmentEgressPolicy"): {ca79Request, func(r ca79Req) proto.Message {
			return &ateenvv1alpha.GetEnvironmentEgressPolicyRequest{Id: r.id, Atespace: r.atespace}
		}},
		envs("CheckEnvironmentEgress"): {ca79Request, func(r ca79Req) proto.Message {
			return &ateenvv1alpha.CheckEnvironmentEgressRequest{Id: r.id, Atespace: r.atespace, Hostnames: []string{"example.com"}}
		}},
		envs("ProbeEnvironment"): {ca79Request, func(r ca79Req) proto.Message {
			return &ateenvv1alpha.ProbeEnvironmentRequest{Id: r.id, Atespace: r.atespace}
		}},
		envs("GetServerInfo"): {ca79None, func(ca79Req) proto.Message {
			return &ateenvv1alpha.GetServerInfoRequest{}
		}},
		envs("GetImageStatus"): {ca79Template, func(r ca79Req) proto.Message {
			return &ateenvv1alpha.GetImageStatusRequest{RootfsImage: ca79Image, Template: r.template, Atespace: r.atespace}
		}},
		envs("EnsureImageTemplate"): {ca79Template, func(r ca79Req) proto.Message {
			return &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: ca79Image, Template: r.template, Atespace: r.atespace}
		}},
		envs("ListPlacementDomains"): {ca79Placement, func(r ca79Req) proto.Message {
			return &ateenvv1alpha.ListPlacementDomainsRequest{Template: r.template, Atespace: r.atespace}
		}},
		envs("WarmImage"): {ca79Template, func(r ca79Req) proto.Message {
			return &ateenvv1alpha.WarmImageRequest{RootfsImage: ca79Image, Template: r.template, Atespace: r.atespace, Nodes: 1, MaxRounds: 1}
		}},
		envs("CheckImagePull"): {ca79Template, func(r ca79Req) proto.Message {
			return &ateenvv1alpha.CheckImagePullRequest{RootfsImage: ca79Image, Template: r.template, Atespace: r.atespace}
		}},
		envs("MintPortCapability"): {ca79Request, func(r ca79Req) proto.Message {
			return &ateenvv1alpha.MintPortCapabilityRequest{Id: r.id, Atespace: r.atespace, Port: 8080}
		}},
		proc("StartProcess"):        guest(&ateenvv1alpha.StartProcessRequest{Command: []string{"true"}}),
		proc("GetProcess"):          guest(&ateenvv1alpha.GetProcessRequest{}),
		proc("StreamProcessOutput"): guest(&ateenvv1alpha.StreamProcessOutputRequest{}),
		proc("WriteProcessInput"):   guest(&ateenvv1alpha.WriteProcessInputRequest{}),
		proc("SignalProcess"):       guest(&ateenvv1alpha.SignalProcessRequest{}),
		proc("ResizeProcess"):       guest(&ateenvv1alpha.ResizeProcessRequest{}),
		fs("ReadFile"):              guest(&ateenvv1alpha.ReadFileRequest{Path: "/x"}),
		fs("WriteFile"):             guest(&ateenvv1alpha.WriteFileRequest{Path: "/x", Chunk: []byte("x")}),
	}
}

// ca79Want returns the atespace a call acts in, by the documented rules,
// from the request message and the guest metadata. An empty atespace
// means the call needs only a principal that some binding names. invalid
// means the call must fail with InvalidArgument.
func ca79Want(kind ca79Kind, msg proto.Message, md metadata.MD) (atespace string, invalid bool) {
	or := func(vals ...string) string {
		for _, v := range vals {
			if v != "" {
				return v
			}
		}
		return DefaultAtespace
	}
	r, _ := msg.(interface{ GetAtespace() string })
	tmpl, _ := msg.(interface {
		GetTemplate() *ateenvv1alpha.Template
	})
	switch kind {
	case ca79Request:
		atespace = or(r.GetAtespace())
	case ca79Template:
		atespace = or(r.GetAtespace(), tmpl.GetTemplate().GetAtespace())
	case ca79Placement:
		if tmpl.GetTemplate() == nil && r.GetAtespace() == "" {
			return "", false
		}
		atespace = or(r.GetAtespace(), tmpl.GetTemplate().GetAtespace())
	case ca79Guest:
		ids := md.Get("x-env-id")
		if len(ids) == 0 || ids[0] == "" || ids[0] == ca79BadID {
			return "", true
		}
		atespace = DefaultAtespace
		if spaces := md.Get("x-env-atespace"); len(spaces) > 0 {
			atespace = or(spaces[0])
		}
	case ca79None:
		return "", false
	}
	return atespace, atespace == ca79BadAtespace
}

// ca79BadID and ca79BadAtespace are an x-env-id and an atespace that are
// not DNS labels (CA-31).
const (
	ca79BadID       = "Bad_ID"
	ca79BadAtespace = "Bad_Space"
)

// ca79Call is one call of a CA-79 or CA-80 sequence and what it did.
type ca79Call struct {
	principal, method string
	msg               proto.Message
	md                metadata.MD
	policy            string // the policy file of the sequence
	fault             string // the Substrate failure injected for the call
	atespace          string // the atespace the call acts in; "" for none
	allowed, invalid  bool   // the truth table's answer; invalid input
	err               error
	handled           int64                // calls that authz passed to a handler
	calls             []fakecontrol.Call   // Substrate RPCs made during the call
	requests          []fakerouter.Request // router requests made during the call
}

// ca79Env is a Server on fakecontrol and fakerouter behind an Authorizer,
// with e1, s1 and the base template in each atespace of the universe.
type ca79Env struct {
	srv     *Server
	conn    *grpc.ClientConn
	control *fakecontrol.Server
	router  *fakerouter.Router
	handled *atomic.Int64 // see serveAuthz
	// failEgress fails the next CreateActorEgressPolicy.
	failEgress atomic.Bool
}

// ca79Faults returns the Substrate failures that a call of method can meet,
// "none" first. Each makes the handler clean up what it created: an actor,
// a fork copy or a tag.
func ca79Faults(method string) []string {
	switch method[strings.LastIndex(method, "/")+1:] {
	case "CreateEnvironment":
		return []string{"none", "CreateActor", "CreateActorEgressPolicy"}
	case "ForkEnvironment":
		return []string{"none", "CreateActor", "CreateTag"}
	case "CreateSnapshot":
		return []string{"none", "CreateTag"}
	case "SetEnvironmentEgressPolicy":
		return []string{"none", "CreateActorEgressPolicy"}
	}
	return []string{"none"}
}

// inject arms fault for the next call. clear disarms what the call did not
// meet.
func (e *ca79Env) inject(fault string) (clear func()) {
	switch fault {
	case "CreateActor":
		e.control.FailCreates(1, codes.Unavailable, "injected")
	case "CreateTag":
		e.control.FailCreateTags(1, codes.Unavailable, true)
	case "CreateActorEgressPolicy":
		e.failEgress.Store(true)
	}
	return func() {
		e.control.FailCreates(0, codes.OK, "")
		e.control.FailCreateTags(0, codes.OK, false)
		e.failEgress.Store(false)
	}
}

// newCA79Env serves policy, written to a new file in dir, on a fresh
// fakecontrol and fakerouter. The fake guest answers e1 and newIDs.
func newCA79Env(t *rapid.T, dir, policy string, u ca79Universe, newIDs []string) *ca79Env {
	f, err := os.CreateTemp(dir, "policy-*.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(policy); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Remove(f.Name()) })
	a, err := NewAuthorizer(f.Name(), func(string, ...any) {})
	if err != nil {
		t.Fatalf("NewAuthorizer(%q): %v", policy, err)
	}
	control := fakecontrol.New()
	controlAddr, stopControl, err := control.Serve()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stopControl)
	router := fakerouter.New()
	routerAddr, stopRouter := router.Serve()
	t.Cleanup(stopRouter)
	guest := grpc.NewServer(grpc.UnknownServiceHandler(func(any, grpc.ServerStream) error {
		return status.Error(codes.FailedPrecondition, "fake guest")
	}))
	t.Cleanup(guest.Stop)
	for _, id := range append([]string{"e1"}, newIDs...) {
		router.Register(id, guest)
	}
	env := &ca79Env{control: control, router: router}
	control.OnCreateEgressPolicy = func(context.Context) error {
		if env.failEgress.Swap(false) {
			return status.Error(codes.Unavailable, "injected")
		}
		return nil
	}
	env.srv, env.conn, env.handled = serveAuthz(t, a, controlAddr, routerAddr)
	srv := env.srv
	ctx := context.Background()
	for _, space := range append(slices.Clone(u.atespaces), u.other) {
		control.AddTemplate(&ateapipb.ActorTemplate{
			Metadata:       &ateapipb.ResourceMetadata{Atespace: space, Name: DefaultTemplate},
			WorkerSelector: &ateapipb.Selector{MatchLabels: map[string]string{"workload": "default-env"}},
			Containers: []*ateapipb.Container{{
				Name:        "guest",
				Image:       "example.com/guest@sha256:" + strings.Repeat("b", 64),
				Command:     []string{"/ko-app/ate-env-guest"},
				WakeupProbe: &ateapipb.WakeupProbe{HttpGet: &ateapipb.HttpGetAction{Path: "/readyz", Port: 80}},
			}},
			SnapshotConfig: &ateapipb.SnapshotConfig{StorageLocation: "gs://bucket/ate-env/"},
		})
		if _, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "e1", Atespace: space}); err != nil {
			t.Fatalf("seed CreateEnvironment e1 in %s: %v", space, err)
		}
		if _, err := srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{Id: "s1", Atespace: space, SourceEnvironmentId: "e1"}); err != nil {
			t.Fatalf("seed CreateSnapshot s1 in %s: %v", space, err)
		}
	}
	return env
}

// invoke sends msg to method as a unary call or as the one message of a
// stream, and returns the call's error, nil when it ends with io.EOF.
func (e *ca79Env) invoke(ctx context.Context, info grpc.MethodInfo, method string, msg proto.Message) error {
	if !info.IsClientStream && !info.IsServerStream {
		return e.conn.Invoke(ctx, method, msg, &emptypb.Empty{})
	}
	s, err := e.conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: info.IsServerStream, ClientStreams: info.IsClientStream}, method)
	if err != nil {
		return err
	}
	if err := s.SendMsg(msg); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	if err := s.CloseSend(); err != nil {
		return err
	}
	for {
		if err := s.RecvMsg(&emptypb.Empty{}); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

// runCA79 checks prop on each call of random sequences: a truth table, a
// policy synthesized from it, and 1 to 12 calls of random methods by random
// principals of the universe, each sequence on a fresh Server. The calls run
// one after another, and each gets the Substrate RPCs, router requests and
// handler entries recorded between its start and its return. The handlers
// make their calls before they return; work left running after a call
// would be counted in the next one.
func runCA79(t *testing.T, prop func(t *rapid.T, c *ca79Call)) {
	u := newCA79Universe()
	methods := ca79Methods()
	gs := grpc.NewServer()
	(&Server{}).Register(gs)
	infos := map[string]grpc.MethodInfo{}
	for svc, info := range gs.GetServiceInfo() {
		for _, m := range info.Methods {
			infos["/"+svc+"/"+m.Name] = m
		}
	}
	served := slices.Sorted(func(yield func(string) bool) {
		for name := range infos {
			if !yield(name) {
				return
			}
		}
	})
	for _, name := range served {
		if _, ok := methods[name]; !ok {
			t.Fatalf("ca79Methods has no entry for %s", name)
		}
	}
	if len(methods) != len(served) {
		t.Fatalf("ca79Methods has %d entries, Register serves %d methods", len(methods), len(served))
	}
	// Atespace fields: empty, each atespace of the universe twice as often,
	// and one that is not a DNS label (1 in 11).
	spaces := []string{"", "", ca79BadAtespace}
	for _, a := range append(slices.Clone(u.atespaces), u.other) {
		spaces = append(spaces, a, a)
	}
	// Each served method once, and the ones with failure paths (ca79Faults)
	// four times, so their cleanups run at the default check count.
	var drawn []string
	for _, name := range served {
		drawn = append(drawn, name)
		if len(ca79Faults(name)) > 1 {
			drawn = append(drawn, name, name, name)
		}
	}
	dir := t.TempDir()
	rapid.Check(t, func(rt *rapid.T) {
		tt := drawCA79Table(rt, u)
		policy := renderCA79Policy(rt, synthesizeCA79Policy(rt, tt))
		n := rapid.IntRange(1, 12).Draw(rt, "calls")
		newIDs := make([]string, n)
		for i := range newIDs {
			newIDs[i] = fmt.Sprintf("n%d", i)
		}
		env := newCA79Env(rt, dir, policy, u, newIDs)
		for i := range n {
			label := func(s string) string { return fmt.Sprintf("call %d %s", i, s) }
			method := rapid.SampledFrom(drawn).Draw(rt, label("method"))
			p := rapid.IntRange(0, len(u.principals)-1).Draw(rt, label("principal"))
			r := ca79Req{
				atespace: rapid.SampledFrom(spaces).Draw(rt, label("atespace")),
				id:       rapid.SampledFrom([]string{"e1", "e1", "e2"}).Draw(rt, label("id")),
				snap:     rapid.SampledFrom([]string{"s1", "s1", "s2"}).Draw(rt, label("snapshot")),
				newID:    newIDs[i],
				newSnap:  fmt.Sprintf("snap-%d", i),
				variant:  rapid.IntRange(0, 2).Draw(rt, label("variant")),
				egress:   rapid.Bool().Draw(rt, label("egress")),
			}
			if rapid.Bool().Draw(rt, label("template")) {
				r.template = &ateenvv1alpha.Template{
					Name:     rapid.SampledFrom([]string{"", DefaultTemplate}).Draw(rt, label("template name")),
					Atespace: rapid.SampledFrom(spaces).Draw(rt, label("template atespace")),
				}
			}
			m := methods[method]
			msg := m.build(r)
			md := metadata.Pairs(testPrincipalKey, u.principals[p])
			if m.kind == ca79Guest {
				for _, id := range rapid.SampledFrom([][]string{nil, {""}, {ca79BadID}, {"e1"}, {"e1"}, {"e1"}, {"e1", "e1"}, {"e1", "e2"}, {"e1", "e2"}}).Draw(rt, label("x-env-id")) {
					md.Append("x-env-id", id)
				}
				for k := range rapid.SampledFrom([]int{0, 1, 1, 2}).Draw(rt, label("x-env-atespace count")) {
					md.Append("x-env-atespace", rapid.SampledFrom(spaces).Draw(rt, label(fmt.Sprintf("x-env-atespace %d", k))))
				}
			}
			c := &ca79Call{principal: u.principals[p], method: method, msg: msg, md: md, policy: policy}
			if faults := ca79Faults(method); len(faults) > 1 {
				c.fault = rapid.SampledFrom(faults).Draw(rt, label("fault"))
			} else {
				c.fault = faults[0]
			}
			c.atespace, c.invalid = ca79Want(m.kind, msg, md)
			if c.atespace == "" {
				c.allowed = tt.named(p)
			} else {
				c.allowed = tt.allows(p, c.atespace)
			}
			callsBefore, requestsBefore, handledBefore := len(env.control.Calls()), len(env.router.Requests()), env.handled.Load()
			ctx, cancel := context.WithTimeout(metadata.NewOutgoingContext(context.Background(), md), 5*time.Second)
			clear := env.inject(c.fault)
			c.err = env.invoke(ctx, infos[method], method, msg)
			clear()
			cancel()
			c.handled = env.handled.Load() - handledBefore
			c.calls = env.control.Calls()[callsBefore:]
			c.requests = env.router.Requests()[requestsBefore:]
			prop(rt, c)
		}
	})
}

func (c *ca79Call) String() string {
	return fmt.Sprintf("%s by %q with %v, metadata %v, failing %s (atespace %q), policy:\n%s", c.method, c.principal, c.msg, c.md, c.fault, c.atespace, c.policy)
}

// TestCA79AuthzMatchesTruthTable checks CA-79: with a policy synthesized
// from a random truth table, each call of each served method by each
// principal reaches its handler exactly when the table allows the
// principal in the atespace the call acts in. A denied call gets the CA-28
// or CA-30 PermissionDenied, an invalid one InvalidArgument (CA-31), and
// neither reaches the handler or makes a Substrate RPC or router request.
func TestCA79AuthzMatchesTruthTable(t *testing.T) {
	runCA79(t, func(t *rapid.T, c *ca79Call) {
		code := status.Code(c.err)
		switch {
		case c.invalid:
			if code != codes.InvalidArgument {
				t.Fatalf("%v: err = %v, want InvalidArgument", c, c.err)
			}
		case !c.allowed:
			want := fmt.Sprintf("principal %q may not use atespace %q", c.principal, c.atespace)
			if c.atespace == "" {
				want = fmt.Sprintf("principal %q is in no binding of the authorization policy", c.principal)
			}
			if code != codes.PermissionDenied || status.Convert(c.err).Message() != want {
				t.Fatalf("%v: err = %v, want PermissionDenied %q", c, c.err, want)
			}
		default:
			if code == codes.PermissionDenied || c.handled != 1 {
				t.Fatalf("%v: err = %v, handler reached %d times, want allowed once", c, c.err, c.handled)
			}
			return
		}
		if c.handled != 0 || len(c.calls) != 0 || len(c.requests) != 0 {
			t.Fatalf("%v: refused call reached the handler %d times and made Substrate RPCs %v and router requests %v, want none", c, c.handled, c.calls, c.requests)
		}
	})
}

// TestCA80HandlerActsInCheckedAtespace checks CA-80: each Substrate RPC
// and router request that an allowed call makes, forks, snapshots and
// rollbacks included, names only the atespace that the call was checked
// in, and none for a call checked without an atespace.
func TestCA80HandlerActsInCheckedAtespace(t *testing.T) {
	runCA79(t, func(t *rapid.T, c *ca79Call) {
		if c.invalid || !c.allowed {
			return
		}
		for _, call := range c.calls {
			for _, a := range call.Atespaces {
				if a != c.atespace {
					t.Fatalf("%v: Substrate %s names atespace %q, want only %q", c, call.Method, a, c.atespace)
				}
			}
		}
		for _, r := range c.requests {
			for _, v := range r.TargetActor {
				if a, _, _ := strings.Cut(v, "/"); a != c.atespace {
					t.Fatalf("%v: router request %s %s targets %q, want atespace %q", c, r.Method, r.Path, v, c.atespace)
				}
			}
		}
	})
}
