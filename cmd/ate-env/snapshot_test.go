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
	"crypto/ecdsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	env "github.com/agent-substrate/env/clients/go"
	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	"github.com/agent-substrate/env/internal/internaltest/testcerts"
	"github.com/agent-substrate/env/internal/routertls"
	"github.com/agent-substrate/env/internal/snapstore"
	"github.com/agent-substrate/env/internal/unknownfields"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

type countingListener struct {
	net.Listener
	accepts atomic.Int64
}

func (l *countingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		l.accepts.Add(1)
	}
	return c, err
}

type recordedRPC struct {
	method string
	req    proto.Message
	auth   []string
}

type snapshotCLIFixture struct {
	control *fakecontrol.Server
	svc     *apiservice.Server
	addr    string
	lis     *countingListener

	mu    sync.Mutex
	calls []recordedRPC
}

func newSnapshotCLIFixture(t *testing.T, opts ...grpc.ServerOption) *snapshotCLIFixture {
	t.Helper()
	control := fakecontrol.New()
	direct := ate.NewControlClient(control.Client())
	t.Cleanup(func() { _ = direct.Close() })

	svc := apiservice.New(direct, "", "")
	t.Cleanup(svc.Close)

	f := &snapshotCLIFixture{control: control, svc: svc}
	record := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		var cloned proto.Message
		if m, ok := req.(proto.Message); ok {
			cloned = proto.Clone(m)
		}
		f.mu.Lock()
		f.calls = append(f.calls, recordedRPC{
			method: info.FullMethod,
			req:    cloned,
			auth:   slices.Clone(md.Get("authorization")),
		})
		f.mu.Unlock()
		return handler(ctx, req)
	}

	serverOpts := append([]grpc.ServerOption{
		grpc.ChainUnaryInterceptor(record, unknownfields.UnaryServerInterceptor()),
	}, opts...)
	grpcServer := grpc.NewServer(serverOpts...)
	ateenvv1alpha.RegisterEnvironmentServiceServer(grpcServer, svc)

	rawLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f.lis = &countingListener{Listener: rawLis}
	f.addr = rawLis.Addr().String()
	go grpcServer.Serve(f.lis)
	t.Cleanup(grpcServer.Stop)
	return f
}

func (f *snapshotCLIFixture) counts() (rpcs int, accepts int64) {
	f.mu.Lock()
	rpcs = len(f.calls)
	f.mu.Unlock()
	return rpcs, f.lis.accepts.Load()
}

func (f *snapshotCLIFixture) lastCall() recordedRPC {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.calls) == 0 {
		return recordedRPC{}
	}
	return f.calls[len(f.calls)-1]
}

func (f *snapshotCLIFixture) callsSince(idx int) []recordedRPC {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls[idx:])
}

func clearCLIEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{"SUBSTRATE_ENV_API", authTokenEnv, authTokenFileEnv, tlsCAFileEnv, tlsServerNameEnv, tlsClientCertEnv} {
		t.Setenv(k, "")
	}
}

func closedLocalAddr(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	if err := lis.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

func seedCLITemplate(control *fakecontrol.Server, atespace, name, uid string) {
	control.AddTemplate(&ateapipb.ActorTemplate{
		Metadata: &ateapipb.ResourceMetadata{
			Atespace: atespace,
			Name:     name,
			Uid:      uid,
		},
		Containers: []*ateapipb.Container{{
			Name:  "guest",
			Image: "example.com/guest@sha256:" + strings.Repeat("a", 64),
		}},
	})
}

func makeCLITag(atespace, name, uid, sourceActor, tmplUID string, scope ateapipb.TagScope, state ateapipb.SnapshotStorageState, uri string, created *timestamppb.Timestamp) *ateapipb.Tag {
	return &ateapipb.Tag{
		Metadata: &ateapipb.ResourceMetadata{
			Atespace:   atespace,
			Name:       name,
			Uid:        uid,
			Version:    1,
			CreateTime: created,
		},
		Scope:       scope,
		SourceActor: &ateapipb.ObjectRef{Atespace: atespace, Name: sourceActor},
		Status: &ateapipb.TagStatus{
			ActorTemplateUid: tmplUID,
			Snapshot: &ateapipb.Snapshot{
				Generation:       1,
				Owner:            ateapipb.SnapshotOwner_SNAPSHOT_OWNER_TAG,
				ActorTemplateUid: tmplUID,
				DurableSnapshot: &ateapipb.SnapshotStorage{
					State:  state,
					Object: &ateapipb.ObjectSnapshot{SnapshotUri: uri},
				},
			},
		},
	}
}

func runCLISplit(t *testing.T, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	var outBuf, errBuf bytes.Buffer
	err = runCLIWithIO(t, t.Context(), &outBuf, &errBuf, args...)
	return outBuf.String(), errBuf.String(), err
}

func runCLIWithIO(t *testing.T, ctx context.Context, out, errOut io.Writer, args ...string) error {
	t.Helper()
	root := newRootCommand(args, nil)
	root.SetOut(out)
	root.SetErr(errOut)
	root.SetArgs(args)
	return root.ExecuteContext(ctx)
}

type failOnWriter struct {
	failOn int
	err    error
	writes int
	buf    bytes.Buffer
}

func (w *failOnWriter) Write(p []byte) (int, error) {
	w.writes++
	if w.writes == w.failOn {
		return 0, w.err
	}
	return w.buf.Write(p)
}

func assertSnapshotJSONKeys(t *testing.T, raw map[string]any) {
	t.Helper()
	wantKeys := []string{
		"id", "atespace", "source_environment_id", "template", "template_uid",
		"status", "origin", "create_time", "expire_time", "labels",
	}
	if len(raw) != len(wantKeys) {
		t.Errorf("snapshot JSON keys = %v, want exact %v", slices.Sorted(maps.Keys(raw)), wantKeys)
	}
	for _, k := range wantKeys {
		if _, ok := raw[k]; !ok {
			t.Errorf("snapshot JSON missing key %q: %v", k, raw)
		}
	}
}

type snapshotEdgeStub struct {
	ateenvv1alpha.UnimplementedEnvironmentServiceServer
	snaps map[string]*ateenvv1alpha.Snapshot

	mu       sync.Mutex
	lists    int
	maxLists int
	listFn   func(call int, req *ateenvv1alpha.ListSnapshotsRequest) (*ateenvv1alpha.ListSnapshotsResponse, error)
	forkResp *ateenvv1alpha.ForkEnvironmentResponse
}

func (s *snapshotEdgeStub) setList(maxCalls int, fn func(call int, req *ateenvv1alpha.ListSnapshotsRequest) (*ateenvv1alpha.ListSnapshotsResponse, error)) {
	s.mu.Lock()
	s.lists = 0
	s.maxLists = maxCalls
	s.listFn = fn
	s.mu.Unlock()
}

func (s *snapshotEdgeStub) listCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lists
}

func (s *snapshotEdgeStub) setFork(resp *ateenvv1alpha.ForkEnvironmentResponse) {
	s.mu.Lock()
	s.forkResp = resp
	s.mu.Unlock()
}

func (s *snapshotEdgeStub) GetSnapshot(_ context.Context, req *ateenvv1alpha.GetSnapshotRequest) (*ateenvv1alpha.GetSnapshotResponse, error) {
	return &ateenvv1alpha.GetSnapshotResponse{Snapshot: s.snaps[req.GetId()]}, nil
}

func (s *snapshotEdgeStub) ListSnapshots(_ context.Context, req *ateenvv1alpha.ListSnapshotsRequest) (*ateenvv1alpha.ListSnapshotsResponse, error) {
	s.mu.Lock()
	s.lists++
	call := s.lists
	maxCalls := s.maxLists
	fn := s.listFn
	s.mu.Unlock()
	if maxCalls > 0 && call > maxCalls {
		return nil, status.Errorf(codes.ResourceExhausted, "stub list call limit %d exceeded", maxCalls)
	}
	return fn(call, req)
}

func (s *snapshotEdgeStub) ForkEnvironment(context.Context, *ateenvv1alpha.ForkEnvironmentRequest) (*ateenvv1alpha.ForkEnvironmentResponse, error) {
	s.mu.Lock()
	resp := s.forkResp
	s.mu.Unlock()
	return resp, nil
}

// TestSN18SnapshotCommands checks SN-18 for `ate-env snapshot` (`create`,
// `get`, `list`, `delete`) and `ate-env fork` (`--from-snapshot`,
// `--snapshot-id`, `--json`, and backward-compatible `fork <id>`), covering
// validation before dialing, pagination across empty filtered pages,
// `--include-internal`, `--force`, error propagation, and auth/TLS/atespace
// flags against an in-process apiservice.Server and fakecontrol.
func TestSN18SnapshotCommands(t *testing.T) {
	clearCLIEnv(t)

	t.Run("help and routing", func(t *testing.T) {
		f := newSnapshotCLIFixture(t)
		for _, tc := range []struct {
			args []string
			want []string
		}{
			{[]string{"snapshot"}, []string{"create", "get", "list", "delete", "--api", "--atespace"}},
			{[]string{"snapshot", "--help"}, []string{"create", "get", "list", "delete", "--api", "--atespace"}},
			{[]string{"snapshot", "-h"}, []string{"create", "get", "list", "delete"}},
			{[]string{"snapshot", "--api", f.addr}, []string{"create", "get", "list", "delete"}},
			{[]string{"snapshot", "create", "--help"}, []string{"--from", "--json", "--api", "--atespace", "leaves any stored tag in place"}},
			{[]string{"snapshot", "get", "--help"}, []string{"--json", "--api", "--atespace"}},
			{[]string{"snapshot", "list", "--help"}, []string{"--include-internal", "--page-size", "--page-token", "--json", "1000 tags per page"}},
			{[]string{"snapshot", "delete", "--help"}, []string{"--force", "--api", "--atespace", "TAG_SCOPE_ATESPACE", "stay refused"}},
			{[]string{"fork", "--help"}, []string{"ate-env fork [<id>] [flags]", "--from-snapshot", "--snapshot-id", "--json", "default egress policy", "leaves any stored tag in place", "50 characters"}},
			{[]string{"fork", "-h"}, []string{"--from-snapshot", "--snapshot-id"}},
		} {
			out, err := runCLI(t, tc.args...)
			if err != nil {
				t.Fatalf("%v: %v\n%s", tc.args, err, out)
			}
			for _, w := range tc.want {
				if !strings.Contains(out, w) {
					t.Errorf("%v output missing %q:\n%s", tc.args, w, out)
				}
			}
		}

		// Unknown subcommands fail without routing to a guest command or dialing.
		for _, args := range [][]string{
			{"snapshot", "bogus"},
			{"snapshot", "--api", f.addr, "bogus"},
			{"snapshot", "nonexistent", "snap-1"},
		} {
			var stderr bytes.Buffer
			code := run(args, &stderr)
			if code != 1 || !strings.Contains(stderr.String(), "ate-env: unknown command") {
				t.Errorf("run(%v) = (%d, %q), want exit 1 and unknown command", args, code, stderr.String())
			}
		}

		if rpcs, accepts := f.counts(); rpcs != 0 || accepts != 0 {
			t.Errorf("help/routing triggered rpcs=%d accepts=%d, want 0, 0", rpcs, accepts)
		}
	})

	t.Run("validation fails before dial", func(t *testing.T) {
		f := newSnapshotCLIFixture(t)
		missingTok := filepath.Join(t.TempDir(), "missing-token")
		cases := []struct {
			name    string
			args    []string
			wantErr string
		}{
			{"create missing id", []string{"snapshot", "create", "--from", "src"}, "accepts 1 arg(s), received 0"},
			{"create empty id", []string{"snapshot", "create", "", "--from", "src"}, "snapshot id must not be empty"},
			{"create extra arg", []string{"snapshot", "create", "s1", "src", "--from", "src"}, "accepts 1 arg(s), received 2"},
			{"create missing from", []string{"snapshot", "create", "s1"}, "--from is required"},
			{"create empty from", []string{"snapshot", "create", "s1", "--from", ""}, "--from must not be empty"},
			{"create empty atespace", []string{"snapshot", "create", "s1", "--from", "src", "--atespace", ""}, "--atespace must not be empty; omit it for the default"},
			{"get missing id", []string{"snapshot", "get"}, "accepts 1 arg(s), received 0"},
			{"get empty id", []string{"snapshot", "get", ""}, "snapshot id must not be empty"},
			{"get extra arg", []string{"snapshot", "get", "s1", "s2"}, "accepts 1 arg(s), received 2"},
			{"get empty atespace", []string{"snapshot", "get", "s1", "--atespace", ""}, "--atespace must not be empty; omit it for the default"},
			{"list extra arg", []string{"snapshot", "list", "extra"}, "unknown command"},
			{"list negative page-size", []string{"snapshot", "list", "--page-size", "-1"}, "--page-size must not be negative"},
			{"list page-size int32 overflow", []string{"snapshot", "list", "--page-size", "2147483648"}, "value out of range"},
			{"list page-size int32 underflow", []string{"snapshot", "list", "--page-size", "-2147483649"}, "value out of range"},
			{"list page-size non-int", []string{"snapshot", "list", "--page-size", "abc"}, "invalid argument"},
			{"list empty atespace", []string{"snapshot", "list", "--atespace", ""}, "--atespace must not be empty; omit it for the default"},
			{"delete missing id", []string{"snapshot", "delete"}, "accepts 1 arg(s), received 0"},
			{"delete empty id", []string{"snapshot", "delete", ""}, "snapshot id must not be empty"},
			{"delete extra arg", []string{"snapshot", "delete", "s1", "s2"}, "accepts 1 arg(s), received 2"},
			{"delete empty atespace", []string{"snapshot", "delete", "s1", "--atespace", "", "--force"}, "--atespace must not be empty; omit it for the default"},
			{"delete empty atespace before subcommand", []string{"snapshot", "--atespace", "", "delete", "s1", "--force"}, "--atespace must not be empty; omit it for the default"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				args := append(slices.Clone(tc.args), "--api", f.addr)
				if _, err := runCLI(t, args...); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Errorf("%v: err = %v, want containing %q", args, err, tc.wantErr)
				}
				// A missing --auth-token-file proves validation precedes auth.newClient.
				argsWithBadAuth := append(slices.Clone(tc.args), "--api", f.addr, "--auth-token-file", missingTok)
				if _, err := runCLI(t, argsWithBadAuth...); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Errorf("%v: err = %v, want containing %q before auth.newClient", argsWithBadAuth, err, tc.wantErr)
				}
			})
		}
		if rpcs, accepts := f.counts(); rpcs != 0 || accepts != 0 {
			t.Errorf("invalid snapshot calls triggered rpcs=%d accepts=%d, want 0, 0", rpcs, accepts)
		}
	})

	t.Run("create get list delete lifecycle", func(t *testing.T) {
		f := newSnapshotCLIFixture(t)
		seedCLITemplate(f.control, apiservice.DefaultAtespace, apiservice.DefaultTemplate, "tmpl-uid-def")
		seedCLITemplate(f.control, "team-a", "custom", "tmpl-uid-a")

		// Empty list in text and JSON.
		out, stderr, err := runCLISplit(t, "snapshot", "list", "--api", f.addr, "--atespace", "team-a")
		if err != nil || stderr != "" {
			t.Fatalf("empty list: err=%v stderr=%q out=%q", err, stderr, out)
		}
		if got := strings.Join(strings.Fields(strings.TrimSpace(out)), " "); got != "ID STATUS ORIGIN SOURCE TEMPLATE CREATED" {
			t.Errorf("empty list header = %q", out)
		}
		jsonOut, err := runCLI(t, "snapshot", "list", "--api", f.addr, "--atespace", "team-a", "--json")
		if err != nil {
			t.Fatalf("empty list --json: %v", err)
		}
		var rawList map[string]any
		if err := json.Unmarshal([]byte(jsonOut), &rawList); err != nil {
			t.Fatalf("decode empty list JSON: %v\n%s", err, jsonOut)
		}
		if arr, ok := rawList["snapshots"].([]any); !ok || len(arr) != 0 {
			t.Errorf("empty list snapshots = %T (%v), want []", rawList["snapshots"], rawList["snapshots"])
		}
		if tok, ok := rawList["next_page_token"].(string); !ok || tok != "" {
			t.Errorf("empty list next_page_token = %T (%v), want empty string", rawList["next_page_token"], rawList["next_page_token"])
		}

		// Create source environments in team-a and the default atespace.
		if out, err := runCLI(t, "create", "src", "--api", f.addr, "--atespace", "team-a", "--template", "custom"); err != nil {
			t.Fatalf("create src: %v\n%s", err, out)
		}
		if out, err := runCLI(t, "create", "src-def", "--api", f.addr); err != nil {
			t.Fatalf("create src-def: %v\n%s", err, out)
		}

		// snapshot create (text).
		out, err = runCLI(t, "snapshot", "create", "snap-1", "--from", "src", "--api", f.addr, "--atespace", "team-a")
		if err != nil {
			t.Fatalf("snapshot create snap-1: %v\n%s", err, out)
		}
		for _, want := range []string{
			"id: snap-1\n",
			"atespace: team-a\n",
			"source environment: src\n",
			"template: team-a/custom\n",
			"template uid: tmpl-uid-a\n",
			"status: ready\n",
			"origin: user\n",
			"create time: ",
		} {
			if !strings.Contains(out, want) {
				t.Errorf("snapshot create output missing %q:\n%s", want, out)
			}
		}
		if strings.Contains(out, "expire time:") || strings.Contains(out, "labels:") {
			t.Errorf("snapshot create printed unset optional fields:\n%s", out)
		}

		// snapshot create (JSON, persistent flags before subcommand).
		jsonOut, err = runCLI(t, "snapshot", "--api", f.addr, "--atespace", "team-a", "create", "snap-2", "--from", "src", "--json")
		if err != nil {
			t.Fatalf("snapshot create snap-2 --json: %v\n%s", err, jsonOut)
		}
		var rawSnap map[string]any
		if err := json.Unmarshal([]byte(jsonOut), &rawSnap); err != nil {
			t.Fatalf("decode create JSON: %v\n%s", err, jsonOut)
		}
		assertSnapshotJSONKeys(t, rawSnap)
		if rawSnap["expire_time"] != nil {
			t.Errorf("expire_time = %v, want null", rawSnap["expire_time"])
		}
		if lbls, ok := rawSnap["labels"].(map[string]any); !ok || len(lbls) != 0 {
			t.Errorf("labels = %T (%v), want {}", rawSnap["labels"], rawSnap["labels"])
		}
		var createdSnap ateenvv1alpha.Snapshot
		if err := protojson.Unmarshal([]byte(jsonOut), &createdSnap); err != nil {
			t.Fatalf("protojson.Unmarshal create: %v\n%s", err, jsonOut)
		}
		if createdSnap.GetId() != "snap-2" || createdSnap.GetAtespace() != "team-a" ||
			createdSnap.GetSourceEnvironmentId() != "src" ||
			createdSnap.GetTemplate().GetName() != "custom" ||
			createdSnap.GetTemplateUid() != "tmpl-uid-a" ||
			createdSnap.GetStatus() != ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_READY ||
			createdSnap.GetOrigin() != ateenvv1alpha.SnapshotOrigin_SNAPSHOT_ORIGIN_USER {
			t.Errorf("created snapshot = %+v", &createdSnap)
		}

		// Snapshot IDs may match top-level CLI subcommand names.
		if out, err := runCLI(t, "snapshot", "create", "snapshot", "--from", "src-def", "--api", f.addr); err != nil {
			t.Fatalf("snapshot create snapshot in default atespace: %v\n%s", err, out)
		}

		// snapshot get (text and JSON).
		getOut, err := runCLI(t, "snapshot", "get", "snap-1", "--api", f.addr, "--atespace", "team-a")
		if err != nil {
			t.Fatalf("snapshot get snap-1: %v\n%s", err, getOut)
		}
		if getOut != out {
			t.Errorf("snapshot get output =\n%s\nwant create output:\n%s", getOut, out)
		}
		getJSON, err := runCLI(t, "snapshot", "get", "snap-1", "--api", f.addr, "--atespace", "team-a", "--json")
		if err != nil {
			t.Fatalf("snapshot get --json: %v\n%s", err, getJSON)
		}
		var gotSnap ateenvv1alpha.Snapshot
		if err := protojson.Unmarshal([]byte(getJSON), &gotSnap); err != nil {
			t.Fatalf("protojson.Unmarshal get: %v\n%s", err, getJSON)
		}
		if gotSnap.GetId() != "snap-1" || gotSnap.GetTemplateUid() != "tmpl-uid-a" {
			t.Errorf("got snapshot = %+v", &gotSnap)
		}

		// Seed a golden tag, a published tag, an internal fork tag, and a tag
		// whose template UID is absent (fakecontrol.AddTag stamps create_time).
		f.control.AddTag(makeCLITag("team-a", "tmpl-uid-a", "g-uid", "tmpl-uid-a", "tmpl-uid-a",
			ateapipb.TagScope_TAG_SCOPE_ATESPACE, ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/golden", nil))
		f.control.AddTag(makeCLITag("team-a", "pub-snap", "p-uid", "src", "tmpl-uid-a",
			ateapipb.TagScope_TAG_SCOPE_PUBLISHED, ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/pub", nil))
		f.control.AddTag(makeCLITag("team-a", "fork-0001", "f-uid", "src", "tmpl-uid-a",
			ateapipb.TagScope_TAG_SCOPE_ATESPACE, ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/fork1",
			timestamppb.New(time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC))))
		f.control.AddTag(makeCLITag("team-a", "orphan-tmpl", "o-uid", "src", "missing-uid",
			ateapipb.TagScope_TAG_SCOPE_ATESPACE, ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/orphan", nil))

		orphanOut, err := runCLI(t, "snapshot", "get", "orphan-tmpl", "--api", f.addr, "--atespace", "team-a")
		if err != nil {
			t.Fatalf("snapshot get orphan-tmpl: %v\n%s", err, orphanOut)
		}
		if !strings.Contains(orphanOut, "template: -\ntemplate uid: missing-uid\n") {
			t.Errorf("orphan-tmpl output =\n%s", orphanOut)
		}

		// List hides golden, published, and fork-* tags by default, and stays in team-a.
		listOut, err := runCLI(t, "snapshot", "list", "--api", f.addr, "--atespace", "team-a")
		if err != nil {
			t.Fatalf("snapshot list: %v\n%s", err, listOut)
		}
		lines := strings.Split(strings.TrimSpace(listOut), "\n")
		if len(lines) != 4 {
			t.Fatalf("list lines = %d, want header + 3 rows:\n%s", len(lines), listOut)
		}
		var rowIDs []string
		for _, line := range lines[1:] {
			fields := strings.Fields(line)
			if len(fields) != 6 {
				t.Fatalf("row %q has %d fields, want 6", line, len(fields))
			}
			rowIDs = append(rowIDs, fields[0])
		}
		if !slices.Equal(rowIDs, []string{"orphan-tmpl", "snap-1", "snap-2"}) {
			t.Errorf("list IDs = %v, want [orphan-tmpl snap-1 snap-2]", rowIDs)
		}
		if fields := strings.Fields(lines[1]); fields[4] != "-" {
			t.Errorf("orphan-tmpl row = %q, want - for template", lines[1])
		} else if _, err := time.Parse(time.RFC3339, fields[5]); err != nil {
			t.Errorf("orphan-tmpl created = %q, want RFC3339: %v", fields[5], err)
		}

		// --include-internal shows fork-0001 while still omitting golden and published tags.
		listAllOut, err := runCLI(t, "snapshot", "list", "--api", f.addr, "--atespace", "team-a", "--include-internal")
		if err != nil {
			t.Fatalf("snapshot list --include-internal: %v\n%s", err, listAllOut)
		}
		allLines := strings.Split(strings.TrimSpace(listAllOut), "\n")
		if len(allLines) != 5 {
			t.Fatalf("list --include-internal lines = %d, want 5:\n%s", len(allLines), listAllOut)
		}
		if fields := strings.Fields(allLines[1]); !slices.Equal(fields, []string{"fork-0001", "ready", "fork", "src", "team-a/custom", "2026-12-28T12:00:00Z"}) {
			t.Errorf("fork-0001 row = %v", fields)
		}

		// Delete unborrowed snapshot succeeds silently.
		delOut, err := runCLI(t, "snapshot", "delete", "snap-2", "--api", f.addr, "--atespace", "team-a")
		if err != nil || delOut != "" {
			t.Fatalf("delete snap-2 = (%q, %v), want empty output and nil", delOut, err)
		}
		if _, err := runCLI(t, "snapshot", "get", "snap-2", "--api", f.addr, "--atespace", "team-a"); !errors.Is(err, env.ErrNotFound) || status.Code(err) != codes.NotFound {
			t.Errorf("get deleted snap-2 = %v, want NotFound", err)
		}

		// Borrowed snapshot refuses delete without --force, then deletes with --force.
		if out, err := runCLI(t, "create", "borrower-1", "--from-snapshot", "snap-1", "--api", f.addr, "--atespace", "team-a"); err != nil {
			t.Fatalf("create borrower-1: %v\n%s", err, out)
		}
		if _, err := runCLI(t, "snapshot", "delete", "snap-1", "--api", f.addr, "--atespace", "team-a"); !errors.Is(err, env.ErrFailedPrecondition) || status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "borrower-1") {
			t.Errorf("delete borrowed snap-1 = %v, want FailedPrecondition naming borrower-1", err)
		}
		if _, err := runCLI(t, "snapshot", "get", "snap-1", "--api", f.addr, "--atespace", "team-a"); err != nil {
			t.Errorf("snap-1 should remain after refused delete: %v", err)
		}
		if out, err := runCLI(t, "snapshot", "delete", "snap-1", "--force", "--api", f.addr, "--atespace", "team-a"); err != nil || out != "" {
			t.Fatalf("delete snap-1 --force = (%q, %v), want empty output and nil", out, err)
		}
		if _, err := runCLI(t, "snapshot", "get", "snap-1", "--api", f.addr, "--atespace", "team-a"); status.Code(err) != codes.NotFound {
			t.Errorf("get force-deleted snap-1 = %v, want NotFound", err)
		}

		// Golden tag refuses delete even with --force.
		if _, err := runCLI(t, "snapshot", "delete", "tmpl-uid-a", "--force", "--api", f.addr, "--atespace", "team-a"); !errors.Is(err, env.ErrFailedPrecondition) || status.Code(err) != codes.FailedPrecondition {
			t.Errorf("delete golden --force = %v, want FailedPrecondition", err)
		}
	})

	t.Run("pagination and empty filtered pages", func(t *testing.T) {
		f := newSnapshotCLIFixture(t)
		seedCLITemplate(f.control, apiservice.DefaultAtespace, apiservice.DefaultTemplate, "aaa-golden")
		seedCLITemplate(f.control, "team-a", "custom", "tmpl-team-a")
		ts := timestamppb.New(time.Date(2026, 12, 28, 15, 0, 0, 0, time.UTC))
		for _, tag := range []*ateapipb.Tag{
			makeCLITag(apiservice.DefaultAtespace, "aaa-golden", "u0", "aaa-golden", "aaa-golden", ateapipb.TagScope_TAG_SCOPE_ATESPACE, ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/0", ts),
			makeCLITag(apiservice.DefaultAtespace, "fork-0001", "u1", "src", "aaa-golden", ateapipb.TagScope_TAG_SCOPE_ATESPACE, ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/1", ts),
			makeCLITag(apiservice.DefaultAtespace, "fork-0002", "u2", "src", "aaa-golden", ateapipb.TagScope_TAG_SCOPE_ATESPACE, ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/2", ts),
			makeCLITag(apiservice.DefaultAtespace, "z-snap-1", "u3", "src", "aaa-golden", ateapipb.TagScope_TAG_SCOPE_ATESPACE, ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/3", ts),
			makeCLITag(apiservice.DefaultAtespace, "z-snap-2", "u4", "src", "aaa-golden", ateapipb.TagScope_TAG_SCOPE_ATESPACE, ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/4", ts),
			makeCLITag("team-a", "fork-team-1", "ua1", "src-a", "tmpl-team-a", ateapipb.TagScope_TAG_SCOPE_ATESPACE, ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/a1", ts),
			makeCLITag("team-a", "z-team-1", "ua2", "src-a", "tmpl-team-a", ateapipb.TagScope_TAG_SCOPE_ATESPACE, ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/a2", ts),
		} {
			f.control.AddTag(tag)
		}

		// Single-page mode forwards --atespace and --include-internal.
		teamOut, stderr, err := runCLISplit(t, "snapshot", "list", "--api", f.addr, "--atespace", "team-a", "--include-internal", "--page-size", "1")
		if err != nil || stderr != "" {
			t.Fatalf("list team-a single page: err=%v stderr=%q out=%q", err, stderr, teamOut)
		}
		if req, ok := f.lastCall().req.(*ateenvv1alpha.ListSnapshotsRequest); !ok ||
			req.GetAtespace() != "team-a" || !req.GetIncludeInternal() || req.GetPageSize() != 1 || req.GetPageToken() != "" {
			t.Errorf("team-a single-page req = %v, want atespace=team-a include_internal=true page_size=1", f.lastCall().req)
		}
		teamLines := strings.Split(strings.TrimSpace(teamOut), "\n")
		if len(teamLines) != 3 ||
			!slices.Equal(strings.Fields(teamLines[1]), []string{"fork-team-1", "ready", "fork", "src-a", "team-a/custom", "2026-12-28T15:00:00Z"}) ||
			!strings.HasPrefix(teamLines[2], "next page token: ") {
			t.Errorf("team-a single-page output = %q", teamOut)
		}

		// Single-page text mode on an empty filtered page prints header and next page token.
		textOut, stderr, err := runCLISplit(t, "snapshot", "list", "--api", f.addr, "--page-size", "2")
		if err != nil || stderr != "" {
			t.Fatalf("list --page-size 2: err=%v stderr=%q out=%q", err, stderr, textOut)
		}
		textLines := strings.Split(strings.TrimSpace(textOut), "\n")
		if len(textLines) != 2 || !strings.HasPrefix(textLines[0], "ID") || !strings.HasPrefix(textLines[1], "next page token: ") {
			t.Fatalf("empty filtered page text = %q, want header and next page token line", textOut)
		}

		// Walk every page via --page-size 1 and --page-token in JSON mode.
		var (
			collected  []string
			emptyPages int
			token      string
			lastToken  string
		)
		const maxPages = 10
		for i := 0; ; i++ {
			if i >= maxPages {
				t.Fatalf("pagination exceeded %d pages (last token %q)", maxPages, token)
			}
			args := []string{"snapshot", "list", "--api", f.addr, "--page-size", "1", "--json"}
			if token != "" {
				args = append(args, "--page-token", token)
			}
			out, err := runCLI(t, args...)
			if err != nil {
				t.Fatalf("list page token=%q: %v\n%s", token, err, out)
			}
			var page ateenvv1alpha.ListSnapshotsResponse
			if err := protojson.Unmarshal([]byte(out), &page); err != nil {
				t.Fatalf("unmarshal page: %v\n%s", err, out)
			}
			if len(page.GetSnapshots()) == 0 && page.GetNextPageToken() != "" {
				emptyPages++
			}
			for _, s := range page.GetSnapshots() {
				collected = append(collected, s.GetId())
			}
			if page.GetNextPageToken() == "" {
				lastToken = token
				break
			}
			token = page.GetNextPageToken()
		}
		if emptyPages != 3 {
			t.Errorf("empty filtered pages with token = %d, want 3", emptyPages)
		}
		if !slices.Equal(collected, []string{"z-snap-1", "z-snap-2"}) {
			t.Errorf("paged IDs = %v, want [z-snap-1 z-snap-2]", collected)
		}

		// Final page in text mode omits next page token.
		finalOut, err := runCLI(t, "snapshot", "list", "--api", f.addr, "--page-size", "1", "--page-token", lastToken)
		if err != nil {
			t.Fatalf("final page: %v\n%s", err, finalOut)
		}
		if !strings.Contains(finalOut, "z-snap-2") || strings.Contains(finalOut, "next page token:") {
			t.Errorf("final page output = %q", finalOut)
		}

		// --page-size above MaxListPageSize passes through for the server to cap.
		if out, err := runCLI(t, "snapshot", "list", "--api", f.addr, "--page-size", "1500", "--json"); err != nil {
			t.Fatalf("list --page-size 1500: %v\n%s", err, out)
		}
		if req, ok := f.lastCall().req.(*ateenvv1alpha.ListSnapshotsRequest); !ok || req.GetPageSize() != 1500 {
			t.Errorf("last ListSnapshotsRequest = %v, want page_size 1500", f.lastCall().req)
		}

		// Explicit --page-size 0 and --page-token "" each read one page only.
		f.control.MaxPageSize = 1
		for _, extra := range [][]string{{"--page-size", "0"}, {"--page-token", ""}} {
			before, _ := f.counts()
			out, err := runCLI(t, append([]string{"snapshot", "list", "--api", f.addr, "--json"}, extra...)...)
			if err != nil {
				t.Fatalf("list %v: %v\n%s", extra, err, out)
			}
			after, _ := f.counts()
			if after-before != 1 {
				t.Errorf("list %v sent %d RPCs, want 1", extra, after-before)
			}
			if req, ok := f.lastCall().req.(*ateenvv1alpha.ListSnapshotsRequest); !ok || req.GetPageSize() != 0 {
				t.Errorf("list %v req = %v, want page_size 0", extra, f.lastCall().req)
			}
			var page ateenvv1alpha.ListSnapshotsResponse
			if err := protojson.Unmarshal([]byte(out), &page); err != nil {
				t.Fatalf("unmarshal %v: %v", extra, err)
			}
			if len(page.GetSnapshots()) != 0 || page.GetNextPageToken() == "" {
				t.Errorf("list %v = %+v, want empty page with non-empty token", extra, &page)
			}
		}

		// Without --page-size or --page-token, list auto-pages at MaxListPageSize
		// across empty filtered pages.
		autoBefore, _ := f.counts()
		autoOut, err := runCLI(t, "snapshot", "list", "--api", f.addr)
		if err != nil {
			t.Fatalf("auto-page list: %v\n%s", err, autoOut)
		}
		autoCalls := f.callsSince(autoBefore)
		if len(autoCalls) != 5 {
			t.Errorf("auto-page list sent %d RPCs, want 5", len(autoCalls))
		}
		for i, c := range autoCalls {
			if req, ok := c.req.(*ateenvv1alpha.ListSnapshotsRequest); !ok || req.GetPageSize() != apiservice.MaxListPageSize {
				t.Errorf("auto-page call %d req = %v, want page_size %d", i, c.req, apiservice.MaxListPageSize)
			}
		}
		if strings.Contains(autoOut, "next page token:") {
			t.Errorf("auto-page list printed next page token:\n%s", autoOut)
		}
		autoLines := strings.Split(strings.TrimSpace(autoOut), "\n")
		if len(autoLines) != 3 || strings.Fields(autoLines[1])[0] != "z-snap-1" || strings.Fields(autoLines[2])[0] != "z-snap-2" {
			t.Errorf("auto-page list output =\n%s", autoOut)
		}

		autoJSON, err := runCLI(t, "snapshot", "list", "--api", f.addr, "--include-internal", "--json")
		if err != nil {
			t.Fatalf("auto-page list --include-internal --json: %v\n%s", err, autoJSON)
		}
		var autoResp ateenvv1alpha.ListSnapshotsResponse
		if err := protojson.Unmarshal([]byte(autoJSON), &autoResp); err != nil {
			t.Fatalf("unmarshal auto-page JSON: %v\n%s", err, autoJSON)
		}
		var autoIDs []string
		for _, s := range autoResp.GetSnapshots() {
			autoIDs = append(autoIDs, s.GetId())
		}
		if !slices.Equal(autoIDs, []string{"fork-0001", "fork-0002", "z-snap-1", "z-snap-2"}) || autoResp.GetNextPageToken() != "" {
			t.Errorf("auto-page --include-internal = (%v, %q)", autoIDs, autoResp.GetNextPageToken())
		}
	})

	t.Run("optional fields escaping pagination errors and writers", func(t *testing.T) {
		bare := &ateenvv1alpha.Snapshot{
			Id:       "snap-bare",
			Atespace: "ate-env",
			Status:   ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_PENDING,
			Origin:   ateenvv1alpha.SnapshotOrigin_SNAPSHOT_ORIGIN_USER,
		}
		ctrl := &ateenvv1alpha.Snapshot{
			Id:                  "a\fb\x1b[2J",
			Atespace:            "ns\nfake",
			SourceEnvironmentId: "src\tcol",
			Template:            &ateenvv1alpha.Template{Atespace: "ta\r", Name: "tn\a"},
			TemplateUid:         "uid\x1b[0m",
			Status:              ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_READY,
			Origin:              ateenvv1alpha.SnapshotOrigin_SNAPSHOT_ORIGIN_USER,
		}
		stub := &snapshotEdgeStub{
			snaps: map[string]*ateenvv1alpha.Snapshot{
				"snap-meta": {
					Id:                  "snap-meta",
					Atespace:            "ate-env",
					SourceEnvironmentId: "dev1",
					Template:            &ateenvv1alpha.Template{Atespace: "ate-env", Name: "default-template"},
					TemplateUid:         "uid-1",
					Status:              ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_READY,
					Origin:              ateenvv1alpha.SnapshotOrigin_SNAPSHOT_ORIGIN_USER,
					CreateTime:          timestamppb.New(time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)),
					ExpireTime:          timestamppb.New(time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)),
					Labels: map[string]string{
						"z-note":        "ok\x1b[2J\nstatus: fake\r",
						"k\x1b[1m\nkey": "v",
						"a-run":         "r1",
					},
				},
				"snap-bare": bare,
				"snap-ctrl": ctrl,
				"snap-odd": {
					Id:         "snap-odd",
					Atespace:   "ate-env",
					Template:   &ateenvv1alpha.Template{Name: "only-name"},
					Status:     ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_DELETING,
					Origin:     ateenvv1alpha.SnapshotOrigin_SNAPSHOT_ORIGIN_FORK,
					CreateTime: &timestamppb.Timestamp{Nanos: -1},
					ExpireTime: &timestamppb.Timestamp{Seconds: 999999999999},
				},
			},
		}
		stub.setList(10, func(int, *ateenvv1alpha.ListSnapshotsRequest) (*ateenvv1alpha.ListSnapshotsResponse, error) {
			return &ateenvv1alpha.ListSnapshotsResponse{
				Snapshots:     []*ateenvv1alpha.Snapshot{bare},
				NextPageToken: "tok\x1b[31m\nloop",
			}, nil
		})
		srv := grpc.NewServer()
		ateenvv1alpha.RegisterEnvironmentServiceServer(srv, stub)
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		go srv.Serve(lis)
		t.Cleanup(srv.Stop)
		addr := lis.Addr().String()

		out, err := runCLI(t, "snapshot", "get", "snap-meta", "--api", addr)
		if err != nil {
			t.Fatalf("get snap-meta: %v", err)
		}
		if strings.ContainsAny(out, "\x1b\r") {
			t.Errorf("get output contains raw control characters: %q", out)
		}
		if !strings.Contains(out, "expire time: 2026-12-29T10:00:00Z\n") {
			t.Errorf("get output missing expire time:\n%s", out)
		}
		if !strings.Contains(out, `labels: a-run=r1,k\x1b[1m\nkey=v,z-note=ok\x1b[2J\nstatus: fake\r`+"\n") {
			t.Errorf("get output missing escaped sorted labels:\n%s", out)
		}

		bareOut, err := runCLI(t, "snapshot", "get", "snap-bare", "--api", addr)
		if err != nil {
			t.Fatalf("get snap-bare: %v", err)
		}
		const wantBare = "id: snap-bare\natespace: ate-env\nsource environment: -\ntemplate: -\ntemplate uid: -\nstatus: pending\norigin: user\ncreate time: -\n"
		if bareOut != wantBare {
			t.Errorf("get snap-bare =\n%s\nwant:\n%s", bareOut, wantBare)
		}

		// Empty Template.Atespace omits the slash; invalid non-nil timestamps
		// render as "-" in text and fail protojson marshaling in --json.
		oddOut, err := runCLI(t, "snapshot", "get", "snap-odd", "--api", addr)
		if err != nil {
			t.Fatalf("get snap-odd: %v", err)
		}
		const wantOdd = "id: snap-odd\natespace: ate-env\nsource environment: -\ntemplate: only-name\ntemplate uid: -\nstatus: deleting\norigin: fork\ncreate time: -\nexpire time: -\n"
		if oddOut != wantOdd {
			t.Errorf("get snap-odd =\n%s\nwant:\n%s", oddOut, wantOdd)
		}
		if _, err := runCLI(t, "snapshot", "get", "snap-odd", "--json", "--api", addr); err == nil {
			t.Error("get snap-odd --json succeeded, want protojson timestamp error")
		}

		// Control characters in id, atespace, source, template, and template_uid
		// are escaped in get and list.
		ctrlOut, err := runCLI(t, "snapshot", "get", "snap-ctrl", "--api", addr)
		if err != nil {
			t.Fatalf("get snap-ctrl: %v", err)
		}
		if strings.ContainsAny(ctrlOut, "\f\x1b\r\t\a") {
			t.Errorf("get snap-ctrl contains raw control characters: %q", ctrlOut)
		}
		const wantCtrl = `id: a\fb\x1b[2J` + "\n" +
			`atespace: ns\nfake` + "\n" +
			`source environment: src\tcol` + "\n" +
			`template: ta\r/tn\a` + "\n" +
			`template uid: uid\x1b[0m` + "\n" +
			"status: ready\norigin: user\ncreate time: -\n"
		if ctrlOut != wantCtrl {
			t.Errorf("get snap-ctrl =\n%s\nwant:\n%s", ctrlOut, wantCtrl)
		}

		pageOut, err := runCLI(t, "snapshot", "list", "--api", addr, "--page-size", "1")
		if err != nil {
			t.Fatalf("list single page: %v", err)
		}
		if strings.Contains(pageOut, "\x1b") || !strings.Contains(pageOut, `next page token: tok\x1b[31m\nloop`+"\n") {
			t.Errorf("single-page output did not escape token: %q", pageOut)
		}
		if pageLines := strings.Split(strings.TrimSpace(pageOut), "\n"); len(pageLines) != 3 ||
			!slices.Equal(strings.Fields(pageLines[1]), []string{"snap-bare", "pending", "user", "-", "-", "-"}) {
			t.Errorf("single-page bare row = %q", pageOut)
		}

		// Repeated page token (1-cycle) stops at 2 calls with empty stdout.
		stub.setList(10, func(int, *ateenvv1alpha.ListSnapshotsRequest) (*ateenvv1alpha.ListSnapshotsResponse, error) {
			return &ateenvv1alpha.ListSnapshotsResponse{
				Snapshots:     []*ateenvv1alpha.Snapshot{bare},
				NextPageToken: "tok\x1b[31m\nloop",
			}, nil
		})
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		var outBuf, errBuf bytes.Buffer
		if err := runCLIWithIO(t, ctx, &outBuf, &errBuf, "snapshot", "list", "--api", addr); err == nil || !strings.Contains(err.Error(), "server repeated page token") {
			t.Errorf("auto-page on repeated token = %v, want repeated page token error", err)
		}
		if got := stub.listCount(); got != 2 || outBuf.Len() != 0 {
			t.Errorf("repeated token calls=%d stdout=%q, want 2 and empty", got, outBuf.String())
		}

		// Repeated page token (2-cycle A -> B -> A) stops at 3 calls with empty stdout.
		tokens := []string{"A", "B", "A"}
		stub.setList(10, func(call int, _ *ateenvv1alpha.ListSnapshotsRequest) (*ateenvv1alpha.ListSnapshotsResponse, error) {
			return &ateenvv1alpha.ListSnapshotsResponse{
				Snapshots:     []*ateenvv1alpha.Snapshot{bare},
				NextPageToken: tokens[(call-1)%len(tokens)],
			}, nil
		})
		outBuf.Reset()
		if err := runCLIWithIO(t, ctx, &outBuf, &errBuf, "snapshot", "list", "--api", addr); err == nil || !strings.Contains(err.Error(), `server repeated page token "A"`) {
			t.Errorf("auto-page on 2-cycle = %v, want repeated page token A", err)
		}
		if got := stub.listCount(); got != 3 || outBuf.Len() != 0 {
			t.Errorf("2-cycle calls=%d stdout=%q, want 3 and empty", got, outBuf.String())
		}

		// Page-2 error leaves stdout empty in both text and JSON modes.
		for _, extra := range [][]string{nil, {"--json"}} {
			stub.setList(10, func(call int, _ *ateenvv1alpha.ListSnapshotsRequest) (*ateenvv1alpha.ListSnapshotsResponse, error) {
				if call == 1 {
					return &ateenvv1alpha.ListSnapshotsResponse{
						Snapshots:     []*ateenvv1alpha.Snapshot{bare},
						NextPageToken: "p2",
					}, nil
				}
				return nil, status.Error(codes.Unavailable, "page 2 down")
			})
			outBuf.Reset()
			args := append([]string{"snapshot", "list", "--api", addr}, extra...)
			err := runCLIWithIO(t, ctx, &outBuf, &errBuf, args...)
			if status.Code(err) != codes.Unavailable || stub.listCount() != 2 || outBuf.Len() != 0 {
				t.Errorf("page-2 error %v: err=%v calls=%d stdout=%q", extra, err, stub.listCount(), outBuf.String())
			}
		}

		// Control characters in snapshot list stay escaped, and a fail-once
		// writer with Id containing '\f' returns the write error.
		stub.setList(10, func(int, *ateenvv1alpha.ListSnapshotsRequest) (*ateenvv1alpha.ListSnapshotsResponse, error) {
			return &ateenvv1alpha.ListSnapshotsResponse{Snapshots: []*ateenvv1alpha.Snapshot{ctrl}}, nil
		})
		ctrlList, err := runCLI(t, "snapshot", "list", "--api", addr)
		if err != nil {
			t.Fatalf("list ctrl: %v", err)
		}
		if strings.ContainsAny(ctrlList, "\f\x1b\r\t\a") {
			t.Errorf("list ctrl contains raw control characters: %q", ctrlList)
		}
		if ctrlLines := strings.Split(strings.TrimSpace(ctrlList), "\n"); len(ctrlLines) != 2 ||
			!slices.Equal(strings.Fields(ctrlLines[1]), []string{`a\fb\x1b[2J`, "ready", "user", `src\tcol`, `ta\r/tn\a`, "-"}) {
			t.Errorf("list ctrl row = %q", ctrlList)
		}
		errWrite := errors.New("boom-write")
		stub.setList(10, func(int, *ateenvv1alpha.ListSnapshotsRequest) (*ateenvv1alpha.ListSnapshotsResponse, error) {
			return &ateenvv1alpha.ListSnapshotsResponse{
				Snapshots: []*ateenvv1alpha.Snapshot{{Id: "a\fb", Status: ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_READY, Origin: ateenvv1alpha.SnapshotOrigin_SNAPSHOT_ORIGIN_USER}},
			}, nil
		})
		fw := &failOnWriter{failOn: 1, err: errWrite}
		if err := runCLIWithIO(t, ctx, fw, &errBuf, "snapshot", "list", "--api", addr); !errors.Is(err, errWrite) {
			t.Errorf("snapshot list on fail-once writer = %v, want %v", err, errWrite)
		}

		// Empty fork --json encodes ids as [], and plain fork returns write errors.
		stub.setFork(&ateenvv1alpha.ForkEnvironmentResponse{SourceTag: "snap-1"})
		emptyFork, err := runCLI(t, "fork", "--from-snapshot", "snap-1", "--json", "--api", addr)
		if err != nil {
			t.Fatalf("empty fork --json: %v", err)
		}
		if strings.TrimSpace(emptyFork) != `{"ids":[],"source_tag":"snap-1"}` {
			t.Errorf("empty fork --json = %q, want {\"ids\":[],\"source_tag\":\"snap-1\"}", emptyFork)
		}
		stub.setFork(&ateenvv1alpha.ForkEnvironmentResponse{
			Environments: []*ateenvv1alpha.Environment{{Id: "copy-0", Atespace: "ate-env"}},
			SourceTag:    "snap-1",
		})
		fw = &failOnWriter{failOn: 1, err: errWrite}
		if err := runCLIWithIO(t, ctx, fw, &errBuf, "fork", "--from-snapshot", "snap-1", "--api", addr); !errors.Is(err, errWrite) {
			t.Errorf("plain fork on failing writer = %v, want %v", err, errWrite)
		}
	})

	t.Run("fork snapshot flags and conflicts", func(t *testing.T) {
		f := newSnapshotCLIFixture(t)
		seedCLITemplate(f.control, "team-a", "custom", "tmpl-uid-a")
		if out, err := runCLI(t, "create", "src", "--api", f.addr, "--atespace", "team-a", "--template", "custom"); err != nil {
			t.Fatalf("create src: %v\n%s", err, out)
		}

		// Backward-compatible fork <id> prints one copy ID per line.
		out, err := runCLI(t, "fork", "src", "--api", f.addr, "--atespace", "team-a", "--count", "2", "--prefix", "legacy")
		if err != nil {
			t.Fatalf("fork src: %v\n%s", err, out)
		}
		if out != "legacy-0\nlegacy-1\n" {
			t.Errorf("fork src output = %q, want legacy-0\\nlegacy-1\\n", out)
		}

		// fork <id> --json exposes the ephemeral source_tag and ids.
		type forkResultJSON struct {
			IDs       []string `json:"ids"`
			SourceTag string   `json:"source_tag"`
		}
		jsonOut, err := runCLI(t, "fork", "src", "--api", f.addr, "--atespace", "team-a", "--count", "1", "--prefix", "ep", "--json")
		if err != nil {
			t.Fatalf("fork src --json: %v\n%s", err, jsonOut)
		}
		var ep forkResultJSON
		if err := json.Unmarshal([]byte(jsonOut), &ep); err != nil {
			t.Fatalf("decode fork --json: %v\n%s", err, jsonOut)
		}
		if !slices.Equal(ep.IDs, []string{"ep-0"}) || !strings.HasPrefix(ep.SourceTag, "fork-") {
			t.Errorf("fork src --json = %+v", ep)
		}

		// fork <id> --snapshot-id saves a SNAPSHOT_ORIGIN_USER snapshot.
		out, err = runCLI(t, "fork", "src", "--snapshot-id", "named-1", "--api", f.addr, "--atespace", "team-a", "--count", "2", "--prefix", "nm")
		if err != nil {
			t.Fatalf("fork --snapshot-id: %v\n%s", err, out)
		}
		if out != "nm-0\nnm-1\n" {
			t.Errorf("fork --snapshot-id output = %q, want nm-0\\nnm-1\\n", out)
		}
		if req, ok := f.lastCall().req.(*ateenvv1alpha.ForkEnvironmentRequest); !ok || req.GetId() != "src" || req.GetSnapshotId() != "named-1" || req.GetSourceSnapshot() != "" {
			t.Errorf("fork --snapshot-id req = %v", f.lastCall().req)
		}
		snapOut, err := runCLI(t, "snapshot", "get", "named-1", "--api", f.addr, "--atespace", "team-a")
		if err != nil || !strings.Contains(snapOut, "origin: user\n") || !strings.Contains(snapOut, "status: ready\n") {
			t.Fatalf("snapshot get named-1 = (%q, %v)", snapOut, err)
		}

		// fork <id> --snapshot-id --json reports source_tag equal to --snapshot-id.
		jsonOut, err = runCLI(t, "fork", "--snapshot-id", "named-2", "src", "--api", f.addr, "--atespace", "team-a", "--count", "1", "--prefix", "nm2", "--json")
		if err != nil {
			t.Fatalf("fork --snapshot-id --json: %v\n%s", err, jsonOut)
		}
		var nm2 forkResultJSON
		if err := json.Unmarshal([]byte(jsonOut), &nm2); err != nil {
			t.Fatalf("decode fork --snapshot-id --json: %v\n%s", err, jsonOut)
		}
		if !slices.Equal(nm2.IDs, []string{"nm2-0"}) || nm2.SourceTag != "named-2" {
			t.Errorf("fork --snapshot-id --json = %+v", nm2)
		}

		// fork --from-snapshot creates copies without creating a new tag.
		tagsBefore := f.control.TagCreates()
		out, err = runCLI(t, "fork", "--from-snapshot", "named-1", "--api", f.addr, "--atespace", "team-a", "--count", "2", "--prefix", "fs")
		if err != nil {
			t.Fatalf("fork --from-snapshot: %v\n%s", err, out)
		}
		if out != "fs-0\nfs-1\n" {
			t.Errorf("fork --from-snapshot output = %q, want fs-0\\nfs-1\\n", out)
		}
		if req, ok := f.lastCall().req.(*ateenvv1alpha.ForkEnvironmentRequest); !ok || req.GetId() != "" || req.GetSourceSnapshot() != "named-1" || req.GetSnapshotId() != "" {
			t.Errorf("fork --from-snapshot req = %v", f.lastCall().req)
		}
		jsonOut, err = runCLI(t, "fork", "--from-snapshot", "named-1", "--api", f.addr, "--atespace", "team-a", "--json")
		if err != nil {
			t.Fatalf("fork --from-snapshot --json: %v\n%s", err, jsonOut)
		}
		var fsRes forkResultJSON
		if err := json.Unmarshal([]byte(jsonOut), &fsRes); err != nil {
			t.Fatalf("decode fork --from-snapshot --json: %v\n%s", err, jsonOut)
		}
		if len(fsRes.IDs) != 1 || !strings.HasPrefix(fsRes.IDs[0], "named-1-") || fsRes.SourceTag != "named-1" {
			t.Errorf("fork --from-snapshot --json = %+v", fsRes)
		}
		if got := f.control.TagCreates(); got != tagsBefore {
			t.Errorf("fork --from-snapshot created %d tags, want 0", got-tagsBefore)
		}

		// Invalid fork combinations fail before dialing and before auth.newClient.
		missingTok := filepath.Join(t.TempDir(), "missing-token")
		rpcsBefore, acceptsBefore := f.counts()
		for _, tc := range []struct {
			name    string
			args    []string
			wantErr string
		}{
			{"from-snapshot then id", []string{"fork", "--from-snapshot", "named-1", "src"}, "--from-snapshot and <id> cannot be used together"},
			{"id then from-snapshot", []string{"fork", "src", "--from-snapshot", "named-1"}, "--from-snapshot and <id> cannot be used together"},
			{"empty from-snapshot with id", []string{"fork", "--from-snapshot", "", "src"}, "--from-snapshot and <id> cannot be used together"},
			{"from-snapshot with empty id", []string{"fork", "--from-snapshot", "named-1", ""}, "--from-snapshot and <id> cannot be used together"},
			{"from-snapshot and snapshot-id", []string{"fork", "--from-snapshot", "named-1", "--snapshot-id", "out"}, "--from-snapshot and --snapshot-id cannot be used together"},
			{"from-snapshot and empty snapshot-id", []string{"fork", "--from-snapshot", "named-1", "--snapshot-id", ""}, "--from-snapshot and --snapshot-id cannot be used together"},
			{"empty from-snapshot", []string{"fork", "--from-snapshot", ""}, "--from-snapshot must not be empty"},
			{"empty snapshot-id", []string{"fork", "src", "--snapshot-id", ""}, "--snapshot-id must not be empty"},
			{"missing both", []string{"fork"}, "provide either <id> or --from-snapshot"},
			{"snapshot-id without id", []string{"fork", "--snapshot-id", "out"}, "provide either <id> or --from-snapshot"},
			{"empty id", []string{"fork", ""}, "environment id must not be empty"},
			{"extra positional arg", []string{"fork", "src", "extra"}, "accepts at most 1 arg(s), received 2"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				args := append(slices.Clone(tc.args), "--api", f.addr)
				if _, err := runCLI(t, args...); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Errorf("%v: err = %v, want containing %q", args, err, tc.wantErr)
				}
				argsBadAuth := append(slices.Clone(tc.args), "--api", f.addr, "--auth-token-file", missingTok)
				if _, err := runCLI(t, argsBadAuth...); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Errorf("%v: err = %v, want containing %q before auth.newClient", argsBadAuth, err, tc.wantErr)
				}
			})
		}
		if rpcs, accepts := f.counts(); rpcs != rpcsBefore || accepts != acceptsBefore {
			t.Errorf("invalid fork calls triggered rpcs=%d accepts=%d, want 0, 0", rpcs-rpcsBefore, accepts-acceptsBefore)
		}
	})

	t.Run("error propagation", func(t *testing.T) {
		f := newSnapshotCLIFixture(t)
		seedCLITemplate(f.control, apiservice.DefaultAtespace, apiservice.DefaultTemplate, "tmpl-uid-1")
		if out, err := runCLI(t, "create", "src", "--api", f.addr); err != nil {
			t.Fatalf("create src: %v\n%s", err, out)
		}
		if out, err := runCLI(t, "snapshot", "create", "exists", "--from", "src", "--api", f.addr); err != nil {
			t.Fatalf("snapshot create exists: %v\n%s", err, out)
		}
		f.control.AddTag(makeCLITag(apiservice.DefaultAtespace, "pending-snap", "pend-uid", "src", "tmpl-uid-1",
			ateapipb.TagScope_TAG_SCOPE_ATESPACE, ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING, "", nil))

		for _, tc := range []struct {
			name     string
			args     []string
			wantCode codes.Code
			sentinel error
		}{
			{"get missing", []string{"snapshot", "get", "missing"}, codes.NotFound, env.ErrNotFound},
			{"create missing source", []string{"snapshot", "create", "s-new", "--from", "missing"}, codes.NotFound, env.ErrNotFound},
			{"delete missing", []string{"snapshot", "delete", "missing"}, codes.NotFound, env.ErrNotFound},
			{"fork missing snapshot", []string{"fork", "--from-snapshot", "missing"}, codes.NotFound, env.ErrNotFound},
			{"create duplicate", []string{"snapshot", "create", "exists", "--from", "src"}, codes.AlreadyExists, nil},
			{"fork duplicate snapshot-id", []string{"fork", "src", "--snapshot-id", "exists"}, codes.AlreadyExists, nil},
			{"fork pending snapshot", []string{"fork", "--from-snapshot", "pending-snap"}, codes.FailedPrecondition, env.ErrFailedPrecondition},
			{"create reserved fork prefix", []string{"snapshot", "create", "fork-bad", "--from", "src"}, codes.InvalidArgument, env.ErrInvalidArgument},
			{"create non-DNS id", []string{"snapshot", "create", "BAD_ID", "--from", "src"}, codes.InvalidArgument, env.ErrInvalidArgument},
			{"list bad page token", []string{"snapshot", "list", "--page-token", "not-a-token"}, codes.InvalidArgument, env.ErrInvalidArgument},
			{"fork reserved snapshot-id", []string{"fork", "src", "--snapshot-id", "fork-bad"}, codes.InvalidArgument, env.ErrInvalidArgument},
		} {
			t.Run(tc.name, func(t *testing.T) {
				args := append(slices.Clone(tc.args), "--api", f.addr)
				_, err := runCLI(t, args...)
				if status.Code(err) != tc.wantCode {
					t.Errorf("%v: code = %v (err=%v), want %v", args, status.Code(err), err, tc.wantCode)
				}
				if tc.sentinel != nil && !errors.Is(err, tc.sentinel) {
					t.Errorf("%v: err = %v, want errors.Is(%v)", args, err, tc.sentinel)
				}
			})
		}

		// Older server returning Unimplemented.
		oldSrv := grpc.NewServer()
		ateenvv1alpha.RegisterEnvironmentServiceServer(oldSrv, &ateenvv1alpha.UnimplementedEnvironmentServiceServer{})
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		go oldSrv.Serve(lis)
		t.Cleanup(oldSrv.Stop)
		oldAddr := lis.Addr().String()
		for _, args := range [][]string{
			{"snapshot", "create", "s1", "--from", "src", "--api", oldAddr},
			{"snapshot", "get", "s1", "--api", oldAddr},
			{"snapshot", "list", "--api", oldAddr},
			{"snapshot", "delete", "s1", "--api", oldAddr},
			{"fork", "--from-snapshot", "s1", "--api", oldAddr},
		} {
			if _, err := runCLI(t, args...); status.Code(err) != codes.Unimplemented {
				t.Errorf("%v: err = %v, want Unimplemented", args, err)
			}
		}
		var stderr bytes.Buffer
		if code := run([]string{"snapshot", "get", "s1", "--api", oldAddr}, &stderr); code != 1 || !strings.Contains(stderr.String(), "Unimplemented") {
			t.Errorf("run(snapshot get old) = (%d, %q), want exit 1 with Unimplemented", code, stderr.String())
		}
	})

	t.Run("auth and TLS flags", func(t *testing.T) {
		const serverName = "ate-env-api.ate-env.svc"
		ca := testcerts.NewAuthority(t, "snap-cli-ca")
		dir := t.TempDir()
		cert := ca.Server(t, serverName)
		var certPEM []byte
		for _, der := range cert.Certificate {
			certPEM = append(certPEM, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...)
		}
		keyDER, err := x509.MarshalECPrivateKey(cert.PrivateKey.(*ecdsa.PrivateKey))
		if err != nil {
			t.Fatal(err)
		}
		keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
		cfg, err := routertls.ServingConfig(
			testcerts.WriteFile(t, dir, "tls.crt", certPEM),
			testcerts.WriteFile(t, dir, "tls.key", keyPEM),
			t.Logf,
		)
		if err != nil {
			t.Fatal(err)
		}
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
		cfg.ClientCAs = ca.Pool()

		f := newSnapshotCLIFixture(t, grpc.Creds(credentials.NewTLS(cfg)))
		api := "https://" + f.addr
		caFile := testcerts.WriteFile(t, dir, "ca.pem", ca.PEM)
		clientCert := testcerts.WriteFile(t, dir, "client.pem", ca.ClientBundle(t, "spiffe://cluster.local/ns/rl/sa/dev"))
		tokFile := filepath.Join(dir, "token")
		if err := os.WriteFile(tokFile, []byte("  file-tok\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		tlsArgs := []string{"--tls-ca-file", caFile, "--tls-server-name", serverName, "--tls-client-cert", clientCert}

		// Flags before subcommand with --auth-token-file.
		beforeArgs := append([]string{"snapshot", "--api", api, "--auth-token-file", tokFile}, tlsArgs...)
		beforeArgs = append(beforeArgs, "list")
		if out, err := runCLI(t, beforeArgs...); err != nil {
			t.Fatalf("snapshot list (flags before subcommand): %v\n%s", err, out)
		}
		if got := f.lastCall().auth; !slices.Equal(got, []string{"Bearer file-tok"}) {
			t.Errorf("auth = %q, want [Bearer file-tok]", got)
		}

		// Flags after subcommand with --auth-token.
		afterArgs := append([]string{"snapshot", "list", "--api", api, "--auth-token", "inline-tok"}, tlsArgs...)
		if out, err := runCLI(t, afterArgs...); err != nil {
			t.Fatalf("snapshot list (flags after subcommand): %v\n%s", err, out)
		}
		if got := f.lastCall().auth; !slices.Equal(got, []string{"Bearer inline-tok"}) {
			t.Errorf("auth = %q, want [Bearer inline-tok]", got)
		}

		// Conflicting auth flags and TLS on plaintext fail before dialing.
		rpcsBefore, acceptsBefore := f.counts()
		if _, err := runCLI(t, "snapshot", "list", "--api", api, "--auth-token", "x", "--auth-token-file", tokFile); err == nil || !strings.Contains(err.Error(), "cannot be used together") {
			t.Errorf("both auth flags = %v, want conflict error", err)
		}
		if _, err := runCLI(t, "snapshot", "--api", f.addr, "list", "--tls-ca-file", caFile); err == nil || !strings.Contains(err.Error(), "https://") {
			t.Errorf("TLS flag on plaintext = %v, want error naming https://", err)
		}
		if rpcs, accepts := f.counts(); rpcs != rpcsBefore || accepts != acceptsBefore {
			t.Errorf("invalid auth/TLS triggered rpcs=%d accepts=%d, want 0, 0", rpcs-rpcsBefore, accepts-acceptsBefore)
		}
	})
}

// TestSN18CreateFromSnapshotFlag checks SN-18 for
// `ate-env create <id> --from-snapshot <snapshot>`: it sets
// CreateEnvironmentRequest.SourceSnapshot with nil Template and empty
// RootfsImage, and fails before dialing or sending any RPC when combined with
// --template, --template-atespace, or --rootfs-image (including explicit empty
// values) or when --from-snapshot is empty.
func TestSN18CreateFromSnapshotFlag(t *testing.T) {
	clearCLIEnv(t)

	f := newSnapshotCLIFixture(t)
	seedCLITemplate(f.control, apiservice.DefaultAtespace, apiservice.DefaultTemplate, "tmpl-uid-def")
	seedCLITemplate(f.control, "team-a", "custom", "tmpl-uid-a")

	if out, err := runCLI(t, "create", "src-a", "--api", f.addr, "--atespace", "team-a", "--template", "custom"); err != nil {
		t.Fatalf("create src-a: %v\n%s", err, out)
	}
	if out, err := runCLI(t, "snapshot", "create", "snap-a", "--from", "src-a", "--api", f.addr, "--atespace", "team-a"); err != nil {
		t.Fatalf("snapshot create snap-a: %v\n%s", err, out)
	}
	if out, err := runCLI(t, "create", "src-def", "--api", f.addr); err != nil {
		t.Fatalf("create src-def: %v\n%s", err, out)
	}
	if out, err := runCLI(t, "snapshot", "create", "snap-def", "--from", "src-def", "--api", f.addr); err != nil {
		t.Fatalf("snapshot create snap-def: %v\n%s", err, out)
	}
	f.control.AddTag(makeCLITag("team-a", "snap-pending", "pend-uid", "src-a", "tmpl-uid-a",
		ateapipb.TagScope_TAG_SCOPE_ATESPACE, ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING, "", nil))

	// Create from snapshot in a named atespace with --worker-selector and --auth-token.
	out, err := runCLI(t, "create", "clone-a", "--from-snapshot", "snap-a",
		"--atespace", "team-a", "--worker-selector", "ate-env/domain=d0",
		"--auth-token", "create-tok", "--api", f.addr)
	if err != nil || out != "" {
		t.Fatalf("create clone-a = (%q, %v), want empty output and nil", out, err)
	}
	call := f.lastCall()
	req, ok := call.req.(*ateenvv1alpha.CreateEnvironmentRequest)
	if !ok {
		t.Fatalf("last request = %T, want *CreateEnvironmentRequest", call.req)
	}
	if req.GetId() != "clone-a" || req.GetAtespace() != "team-a" || req.GetSourceSnapshot() != "snap-a" ||
		req.Template != nil || req.GetRootfsImage() != "" ||
		!maps.Equal(req.GetWorkerSelector(), map[string]string{"ate-env/domain": "d0"}) {
		t.Errorf("CreateEnvironmentRequest = %+v (Template=%v)", req, req.Template)
	}
	if !slices.Equal(call.auth, []string{"Bearer create-tok"}) {
		t.Errorf("auth = %q, want [Bearer create-tok]", call.auth)
	}

	var foundClone bool
	for _, a := range f.control.Created() {
		if a.GetMetadata().GetAtespace() == "team-a" && a.GetMetadata().GetName() == "clone-a" {
			foundClone = true
			if a.GetSourceTag().GetName() != "snap-a" || a.GetActorTemplate().GetName() != "custom" {
				t.Errorf("created actor source_tag=%v template=%v", a.GetSourceTag(), a.GetActorTemplate())
			}
		}
	}
	if !foundClone {
		t.Fatal("clone-a missing from fakecontrol.Created()")
	}

	// Default atespace leaves Template nil and RootfsImage empty.
	if out, err := runCLI(t, "create", "clone-def", "--from-snapshot", "snap-def", "--api", f.addr); err != nil {
		t.Fatalf("create clone-def: %v\n%s", err, out)
	}
	defReq, ok := f.lastCall().req.(*ateenvv1alpha.CreateEnvironmentRequest)
	if !ok || defReq.GetAtespace() != apiservice.DefaultAtespace || defReq.GetSourceSnapshot() != "snap-def" ||
		defReq.Template != nil || defReq.GetRootfsImage() != "" {
		t.Errorf("default CreateEnvironmentRequest = %+v", defReq)
	}

	// Server errors propagate with their gRPC codes and SDK sentinels.
	for _, tc := range []struct {
		name     string
		snap     string
		wantCode codes.Code
		sentinel error
	}{
		{"missing snapshot", "no-such-snap", codes.NotFound, env.ErrNotFound},
		{"pending snapshot", "snap-pending", codes.FailedPrecondition, env.ErrFailedPrecondition},
		{"invalid snapshot id", "BAD_SNAP", codes.InvalidArgument, env.ErrInvalidArgument},
	} {
		_, err := runCLI(t, "create", "bad-clone", "--from-snapshot", tc.snap, "--atespace", "team-a", "--api", f.addr)
		if status.Code(err) != tc.wantCode || !errors.Is(err, tc.sentinel) {
			t.Errorf("%s: err = %v, want code %v and %v", tc.name, err, tc.wantCode, tc.sentinel)
		}
	}

	// Conflicting flags, empty --from-snapshot, and reserved IDs fail before
	// auth.newClient, dialing, or any RPC.
	closedAddr := closedLocalAddr(t)
	missingTok := filepath.Join(t.TempDir(), "missing-token")
	rpcsBefore, acceptsBefore := f.counts()
	for _, tc := range []struct {
		name    string
		args    []string
		wantErr string
	}{
		{"with template", []string{"create", "c1", "--from-snapshot", "snap-a", "--template", "custom"}, "--from-snapshot and --template cannot be used together"},
		{"with default template", []string{"create", "c1", "--from-snapshot", "snap-a", "--template", "default-template"}, "--from-snapshot and --template cannot be used together"},
		{"with empty template", []string{"create", "c1", "--from-snapshot", "snap-a", "--template", ""}, "--from-snapshot and --template cannot be used together"},
		{"with template-atespace", []string{"create", "c1", "--from-snapshot", "snap-a", "--template-atespace", "team-a"}, "--from-snapshot and --template-atespace cannot be used together"},
		{"with empty template-atespace", []string{"create", "c1", "--from-snapshot", "snap-a", "--template-atespace", ""}, "--from-snapshot and --template-atespace cannot be used together"},
		{"with rootfs-image", []string{"create", "c1", "--from-snapshot", "snap-a", "--rootfs-image", "example.com/img@sha256:abc"}, "--from-snapshot and --rootfs-image cannot be used together"},
		{"with empty rootfs-image", []string{"create", "c1", "--from-snapshot", "snap-a", "--rootfs-image", ""}, "--from-snapshot and --rootfs-image cannot be used together"},
		{"empty from-snapshot", []string{"create", "c1", "--from-snapshot", ""}, "--from-snapshot must not be empty"},
		{"empty from-snapshot with template", []string{"create", "c1", "--from-snapshot", "", "--template", "custom"}, "--from-snapshot and --template cannot be used together"},
		{"reserved env id snapshot", []string{"create", "snapshot", "--from-snapshot", "snap-a"}, "reserved"},
		{"invalid worker-selector", []string{"create", "c1", "--from-snapshot", "snap-a", "--worker-selector", "bad"}, `--worker-selector "bad": want key=value`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, extra := range [][]string{
				{"--api", f.addr},
				{"--api", closedAddr},
				{"--api", f.addr, "--auth-token-file", missingTok},
			} {
				args := append(slices.Clone(tc.args), extra...)
				if _, err := runCLI(t, args...); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Errorf("%v: err = %v, want containing %q", args, err, tc.wantErr)
				}
			}
		})
	}
	var stderr bytes.Buffer
	if code := run([]string{"create", "c1", "--from-snapshot", "snap-a", "--template", "", "--api", f.addr}, &stderr); code != 1 || !strings.Contains(stderr.String(), "--from-snapshot and --template cannot be used together") {
		t.Errorf("run(conflict) = (%d, %q), want exit 1 and conflict error", code, stderr.String())
	}
	if _, err := runCLI(t, "create", "c1", "--from-snapshot", "snap-a", "--api", f.addr, "--tls-ca-file", missingTok); err == nil || !strings.Contains(err.Error(), "https://") {
		t.Errorf("TLS flag on plaintext = %v, want error naming https://", err)
	}
	if rpcs, accepts := f.counts(); rpcs != rpcsBefore || accepts != acceptsBefore {
		t.Errorf("rejected create calls triggered rpcs=%d accepts=%d, want 0, 0", rpcs-rpcsBefore, accepts-acceptsBefore)
	}
}

func enableCLISnapshotStore(t *testing.T, svc *apiservice.Server) *snapstore.Store {
	t.Helper()
	kube := fake.NewSimpleClientset()
	var seq atomic.Int64
	kube.PrependReactor("create", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		cm := a.(k8stesting.CreateAction).GetObject().(*corev1.ConfigMap)
		n := seq.Add(1)
		cm.UID = types.UID(fmt.Sprintf("cli-snap-%d", n))
		cm.ResourceVersion = strconv.FormatInt(n, 10)
		cm.CreationTimestamp = metav1.Now()
		return false, nil, nil
	})
	kube.PrependReactor("update", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		cm := a.(k8stesting.UpdateAction).GetObject().(*corev1.ConfigMap)
		cm.ResourceVersion = strconv.FormatInt(seq.Add(1), 10)
		return false, nil, nil
	})
	store := snapstore.New(kube.CoreV1().ConfigMaps(apiservice.DefaultAtespace), apiservice.DefaultAtespace)
	if err := store.Run(t.Context(), 5*time.Second); err != nil {
		t.Fatal(err)
	}
	svc.SnapshotStore = store
	return store
}

type pagedSelectorSnapshotServer struct {
	ateenvv1alpha.UnimplementedEnvironmentServiceServer
	mu   sync.Mutex
	reqs []*ateenvv1alpha.ListSnapshotsRequest
}

func (s *pagedSelectorSnapshotServer) ListSnapshots(_ context.Context, req *ateenvv1alpha.ListSnapshotsRequest) (*ateenvv1alpha.ListSnapshotsResponse, error) {
	s.mu.Lock()
	s.reqs = append(s.reqs, proto.Clone(req).(*ateenvv1alpha.ListSnapshotsRequest))
	s.mu.Unlock()
	if req.GetPageToken() == "" {
		return &ateenvv1alpha.ListSnapshotsResponse{
			Snapshots:     []*ateenvv1alpha.Snapshot{{Id: "p1", Status: ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_READY, Origin: ateenvv1alpha.SnapshotOrigin_SNAPSHOT_ORIGIN_USER}},
			NextPageToken: "p1",
		}, nil
	}
	return &ateenvv1alpha.ListSnapshotsResponse{
		Snapshots: []*ateenvv1alpha.Snapshot{{Id: "p2", Status: ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_READY, Origin: ateenvv1alpha.SnapshotOrigin_SNAPSHOT_ORIGIN_USER}},
	}, nil
}

// TestSN17SnapshotPolicyCommands checks SN-17 on the ate-env CLI: snapshot
// create --ttl/--label, snapshot list --label-selector (single-page and
// auto-page), snapshot ttl, and fork --snapshot-ttl, including pre-dial
// validation, wire-field omission when flags are unset, and store-off refusal.
func TestSN17SnapshotPolicyCommands(t *testing.T) {
	clearCLIEnv(t)

	// Help lists snapshot ttl and the new flags.
	helpOut, err := runCLI(t, "snapshot", "--help")
	if err != nil || !strings.Contains(helpOut, "ttl") {
		t.Fatalf("snapshot --help = (%q, %v), want ttl subcommand", helpOut, err)
	}

	// Store-off fixture: pre-dial validation, omitted wire fields, and FailedPrecondition.
	off := newSnapshotCLIFixture(t)
	seedCLITemplate(off.control, apiservice.DefaultAtespace, apiservice.DefaultTemplate, "tmpl-uid-1")
	missingTok := filepath.Join(t.TempDir(), "missing-token")

	for _, tc := range []struct {
		name    string
		args    []string
		wantErr string
	}{
		{"create negative ttl", []string{"snapshot", "create", "s1", "--from", "src", "--ttl=-5s"}, "--ttl must not be negative"},
		{"create label missing eq", []string{"snapshot", "create", "s1", "--from", "src", "--label", "bad"}, `--label "bad": want key=value`},
		{"create label empty key", []string{"snapshot", "create", "s1", "--from", "src", "--label", "=v"}, `--label "=v": want key=value`},
		{"create label dup key", []string{"snapshot", "create", "s1", "--from", "src", "--label", "k=1", "--label", "k=2"}, "--label k is given twice"},
		{"list selector missing eq", []string{"snapshot", "list", "--label-selector", "bad"}, `--label-selector "bad": want key=value`},
		{"list selector empty key", []string{"snapshot", "list", "--label-selector", "=v"}, `--label-selector "=v": want key=value`},
		{"list selector dup key", []string{"snapshot", "list", "--label-selector", "k=1", "--label-selector", "k=1"}, "--label-selector k is given twice"},
		{"ttl missing args", []string{"snapshot", "ttl", "s1"}, "accepts 2 arg(s)"},
		{"ttl extra args", []string{"snapshot", "ttl", "s1", "1h", "extra"}, "accepts 2 arg(s)"},
		{"ttl empty id", []string{"snapshot", "ttl", "", "1h"}, "snapshot id must not be empty"},
		{"ttl empty atespace", []string{"snapshot", "ttl", "s1", "1h", "--atespace", ""}, "--atespace must not be empty"},
		{"ttl bad duration", []string{"snapshot", "ttl", "s1", "nope"}, `invalid duration "nope"`},
		{"ttl negative shorthand", []string{"snapshot", "ttl", "s1", "-5s"}, "unknown shorthand flag"},
		{"fork snapshot-ttl without snapshot-id", []string{"fork", "src", "--snapshot-ttl", "1h"}, "--snapshot-ttl requires --snapshot-id"},
		{"fork snapshot-ttl zero without snapshot-id", []string{"fork", "src", "--snapshot-ttl", "0s"}, "--snapshot-ttl requires --snapshot-id"},
		{"fork snapshot-ttl bare zero without snapshot-id", []string{"fork", "src", "--snapshot-ttl", "0"}, "--snapshot-ttl requires --snapshot-id"},
		{"fork snapshot-ttl with from-snapshot", []string{"fork", "--from-snapshot", "s1", "--snapshot-ttl", "1h"}, "--from-snapshot and --snapshot-ttl cannot be used together"},
		{"fork snapshot-ttl zero with from-snapshot", []string{"fork", "--from-snapshot", "s1", "--snapshot-ttl", "0"}, "--from-snapshot and --snapshot-ttl cannot be used together"},
		{"fork snapshot-ttl negative", []string{"fork", "src", "--snapshot-id", "s1", "--snapshot-ttl=-1s"}, "--snapshot-ttl must not be negative"},
	} {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			args := append(slices.Clone(tc.args), "--api", off.addr, "--auth-token-file", missingTok)
			if _, err := runCLI(t, args...); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("%v: err = %v, want containing %q", args, err, tc.wantErr)
			}
		})
	}
	// Put flags before "--" so cobra passes -5s as the duration argument.
	if _, err := runCLI(t, "snapshot", "ttl", "--api", off.addr, "--auth-token-file", missingTok, "s1", "--", "-5s"); err == nil || !strings.Contains(err.Error(), "duration must not be negative") {
		t.Errorf("snapshot ttl -- -5s: err = %v, want negative duration error", err)
	}
	if rpcs, accepts := off.counts(); rpcs != 0 || accepts != 0 {
		t.Fatalf("invalid commands triggered rpcs=%d accepts=%d, want 0, 0", rpcs, accepts)
	}

	if _, err := runCLI(t, "create", "src", "--api", off.addr); err != nil {
		t.Fatal(err)
	}
	// Omitting new flags sends no new wire fields.
	if _, err := runCLI(t, "snapshot", "create", "legacy", "--from", "src", "--api", off.addr); err != nil {
		t.Fatal(err)
	}
	if req := off.lastCall().req.(*ateenvv1alpha.CreateSnapshotRequest); req.TimeToLive != nil || len(req.Labels) != 0 {
		t.Errorf("legacy snapshot create sent policy fields: %+v", req)
	}
	if _, err := runCLI(t, "snapshot", "list", "--api", off.addr); err != nil {
		t.Fatal(err)
	}
	if req := off.lastCall().req.(*ateenvv1alpha.ListSnapshotsRequest); len(req.LabelSelector) != 0 {
		t.Errorf("legacy snapshot list sent label_selector: %+v", req)
	}
	if _, err := runCLI(t, "fork", "src", "--snapshot-id", "legacy-fork", "--prefix", "lf", "--api", off.addr); err != nil {
		t.Fatal(err)
	}
	if req := off.lastCall().req.(*ateenvv1alpha.ForkEnvironmentRequest); req.SnapshotTimeToLive != nil {
		t.Errorf("legacy fork sent snapshot_time_to_live: %+v", req)
	}
	// Explicit --ttl 0 and --snapshot-ttl 0 omit the wire field for older servers
	// and succeed with the store off.
	for i, zero := range []string{"0", "0s"} {
		snapID := fmt.Sprintf("zero-snap-%d", i)
		if _, err := runCLI(t, "snapshot", "create", snapID, "--from", "src", "--ttl", zero, "--api", off.addr); err != nil {
			t.Fatalf("snapshot create --ttl %s (store off): %v", zero, err)
		}
		if req := off.lastCall().req.(*ateenvv1alpha.CreateSnapshotRequest); req.TimeToLive != nil {
			t.Errorf("snapshot create --ttl %s req.TimeToLive = %v, want nil", zero, req.TimeToLive)
		}
		forkID := fmt.Sprintf("zero-fork-%d", i)
		if _, err := runCLI(t, "fork", "src", "--snapshot-id", forkID, "--snapshot-ttl", zero, "--prefix", fmt.Sprintf("zf%d", i), "--api", off.addr); err != nil {
			t.Fatalf("fork --snapshot-ttl %s (store off): %v", zero, err)
		}
		if req := off.lastCall().req.(*ateenvv1alpha.ForkEnvironmentRequest); req.SnapshotTimeToLive != nil {
			t.Errorf("fork --snapshot-ttl %s req.SnapshotTimeToLive = %v, want nil", zero, req.SnapshotTimeToLive)
		}
	}
	// Positive TTL, labels, label-selector, and snapshot ttl fail with FailedPrecondition when store is off.
	for _, args := range [][]string{
		{"snapshot", "create", "off-1", "--from", "src", "--ttl", "1h"},
		{"snapshot", "create", "off-2", "--from", "src", "--label", "run=r1"},
		{"snapshot", "list", "--label-selector", "run=r1"},
		{"snapshot", "ttl", "legacy", "0"},
		{"fork", "src", "--snapshot-id", "off-3", "--snapshot-ttl", "1h"},
	} {
		_, err := runCLI(t, append(args, "--api", off.addr)...)
		if !errors.Is(err, env.ErrFailedPrecondition) {
			t.Errorf("store off %v: err = %v, want ErrFailedPrecondition", args, err)
		}
	}

	// Store-on fixture: end-to-end create, list, ttl, and fork.
	f := newSnapshotCLIFixture(t)
	seedCLITemplate(f.control, apiservice.DefaultAtespace, apiservice.DefaultTemplate, "tmpl-uid-1")
	store := enableCLISnapshotStore(t, f.svc)
	waitRec := func(id string, want func(snapstore.Record, bool) bool) {
		t.Helper()
		for dl := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
			r, ok, err := store.Get(apiservice.DefaultAtespace, id)
			if err != nil {
				t.Fatal(err)
			}
			if want(r, ok) {
				return
			}
			if time.Now().After(dl) {
				t.Fatalf("timed out waiting for record %q", id)
			}
		}
	}
	if _, err := runCLI(t, "create", "src", "--api", f.addr); err != nil {
		t.Fatal(err)
	}

	// StringArrayVar preserves commas, empty values, and '=' inside values.
	createOut, err := runCLI(t, "snapshot", "create", "snap-b", "--from", "src",
		"--ttl", "30m",
		"--label", "run=r1",
		"--label", "csv=a,b,c",
		"--label", "eq=x=y",
		"--label", "empty=",
		"--json", "--api", f.addr)
	if err != nil {
		t.Fatalf("snapshot create snap-b: %v", err)
	}
	var created ateenvv1alpha.Snapshot
	if err := protojson.Unmarshal([]byte(createOut), &created); err != nil {
		t.Fatalf("unmarshal create JSON: %v", err)
	}
	wantLabels := map[string]string{"run": "r1", "csv": "a,b,c", "eq": "x=y", "empty": ""}
	if !maps.Equal(created.GetLabels(), wantLabels) || created.GetExpireTime() == nil {
		t.Fatalf("created = %+v, want labels %v and expire_time", &created, wantLabels)
	}

	if _, err := runCLI(t, "snapshot", "create", "snap-a", "--from", "src", "--label", "run=r1", "--api", f.addr); err != nil {
		t.Fatal(err)
	}
	waitRec("snap-a", func(_ snapstore.Record, ok bool) bool { return ok })
	waitRec("snap-b", func(_ snapstore.Record, ok bool) bool { return ok })

	// Single-page selector list and comma-bearing selector.
	pageOut, err := runCLI(t, "snapshot", "list", "--label-selector", "run=r1", "--page-size", "1", "--json", "--api", f.addr)
	if err != nil {
		t.Fatalf("snapshot list page 1: %v", err)
	}
	var page ateenvv1alpha.ListSnapshotsResponse
	if err := protojson.Unmarshal([]byte(pageOut), &page); err != nil {
		t.Fatal(err)
	}
	if len(page.GetSnapshots()) != 1 || page.GetSnapshots()[0].GetId() != "snap-a" || page.GetNextPageToken() != "snap-a" {
		t.Errorf("page 1 = %+v, want [snap-a] next=snap-a", &page)
	}
	csvOut, err := runCLI(t, "snapshot", "list", "--label-selector", "csv=a,b,c", "--label-selector", "empty=", "--api", f.addr)
	if err != nil || !strings.Contains(csvOut, "snap-b") || strings.Contains(csvOut, "snap-a") {
		t.Errorf("snapshot list csv = (%q, %v), want only snap-b", csvOut, err)
	}

	// snapshot ttl: set (text), clear with "0" (JSON), clear with "0s" (text).
	ttlOut, err := runCLI(t, "snapshot", "ttl", "snap-a", "2h", "--api", f.addr)
	if err != nil || !strings.Contains(ttlOut, "expire time: ") || !strings.Contains(ttlOut, "labels: run=r1") {
		t.Fatalf("snapshot ttl 2h = (%q, %v)", ttlOut, err)
	}
	clearJSON, err := runCLI(t, "snapshot", "ttl", "snap-a", "0", "--json", "--api", f.addr)
	if err != nil {
		t.Fatalf("snapshot ttl 0: %v", err)
	}
	if req := f.lastCall().req.(*ateenvv1alpha.SetSnapshotTimeToLiveRequest); req.TimeToLive == nil || req.TimeToLive.AsDuration() != 0 {
		t.Errorf("snapshot ttl 0 sent TimeToLive = %v, want 0s", req.TimeToLive)
	}
	var cleared ateenvv1alpha.Snapshot
	if err := protojson.Unmarshal([]byte(clearJSON), &cleared); err != nil {
		t.Fatal(err)
	}
	if cleared.GetExpireTime() != nil || !maps.Equal(cleared.GetLabels(), map[string]string{"run": "r1"}) {
		t.Errorf("cleared = %+v, want nil expire_time and run=r1", &cleared)
	}
	clearText, err := runCLI(t, "snapshot", "ttl", "snap-a", "0s", "--api", f.addr)
	if err != nil || strings.Contains(clearText, "expire time:") {
		t.Errorf("snapshot ttl 0s = (%q, %v), want no expire time line", clearText, err)
	}

	// fork --snapshot-id --snapshot-ttl.
	if _, err := runCLI(t, "fork", "src", "--snapshot-id", "snap-fork", "--snapshot-ttl", "45m", "--prefix", "sf", "--api", f.addr); err != nil {
		t.Fatalf("fork --snapshot-ttl: %v", err)
	}
	if req := f.lastCall().req.(*ateenvv1alpha.ForkEnvironmentRequest); req.GetSnapshotTimeToLive().AsDuration() != 45*time.Minute {
		t.Errorf("fork req.SnapshotTimeToLive = %v, want 45m", req.GetSnapshotTimeToLive())
	}
	waitRec("snap-fork", func(r snapstore.Record, ok bool) bool { return ok && !r.ExpireTime.IsZero() })

	// Auto-paging forwards --label-selector on every page request.
	paged := &pagedSelectorSnapshotServer{}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	ateenvv1alpha.RegisterEnvironmentServiceServer(gs, paged)
	go gs.Serve(lis)
	t.Cleanup(gs.Stop)
	autoOut, err := runCLI(t, "snapshot", "list", "--label-selector", "run=r1", "--label-selector", "csv=a,b", "--json", "--api", lis.Addr().String())
	if err != nil {
		t.Fatalf("auto-page list: %v", err)
	}
	var autoResp ateenvv1alpha.ListSnapshotsResponse
	if err := protojson.Unmarshal([]byte(autoOut), &autoResp); err != nil {
		t.Fatal(err)
	}
	if len(autoResp.GetSnapshots()) != 2 || autoResp.GetSnapshots()[0].GetId() != "p1" || autoResp.GetSnapshots()[1].GetId() != "p2" {
		t.Errorf("auto-page snapshots = %+v, want [p1 p2]", &autoResp)
	}
	paged.mu.Lock()
	reqs := paged.reqs
	paged.mu.Unlock()
	if len(reqs) != 2 {
		t.Fatalf("auto-page requests = %d, want 2", len(reqs))
	}
	for i, r := range reqs {
		if r.GetPageSize() != apiservice.MaxListPageSize || !maps.Equal(r.GetLabelSelector(), map[string]string{"run": "r1", "csv": "a,b"}) {
			t.Errorf("page %d req = %+v", i, r)
		}
	}
}
