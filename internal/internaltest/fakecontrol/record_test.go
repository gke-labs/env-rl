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

package fakecontrol_test

import (
	"context"
	"crypto/tls"
	"slices"
	"testing"

	"github.com/gke-labs/env-rl/internal/internaltest/fakecontrol"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

// TestCallsRecordAtespaces checks that the gRPC server of Serve records
// each request with every atespace it names, at any depth, and the name of
// an Atespace resource or reference, failed calls included.
func TestCallsRecordAtespaces(t *testing.T) {
	s := fakecontrol.New()
	addr, stop, err := s.Serve()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stop)
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{InsecureSkipVerify: true})))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	c := ateapipb.NewControlClient(conn)
	ctx := context.Background()
	_, _ = c.GetActor(ctx, &ateapipb.GetActorRequest{Actor: &ateapipb.ObjectRef{Atespace: "a", Name: "x"}})
	_, _ = c.GetAtespace(ctx, &ateapipb.GetAtespaceRequest{Atespace: &ateapipb.ObjectRef{Name: "b"}})
	_, _ = c.CreateAtespace(ctx, &ateapipb.CreateAtespaceRequest{Atespace: &ateapipb.Atespace{Metadata: &ateapipb.ResourceMetadata{Name: "c"}}})
	_, _ = c.CreateActor(ctx, &ateapipb.CreateActorRequest{Actor: &ateapipb.Actor{
		Metadata:      &ateapipb.ResourceMetadata{Atespace: "d", Name: "x"},
		ActorTemplate: &ateapipb.ObjectRef{Atespace: "e", Name: "t"},
	}})
	_, _ = c.ListActors(ctx, &ateapipb.ListActorsRequest{Atespace: "f"})
	_, _ = c.ListWorkers(ctx, &ateapipb.ListWorkersRequest{})
	want := []fakecontrol.Call{
		{Method: ateapipb.Control_GetActor_FullMethodName, Atespaces: []string{"a"}},
		{Method: ateapipb.Control_GetAtespace_FullMethodName, Atespaces: []string{"b"}},
		{Method: ateapipb.Control_CreateAtespace_FullMethodName, Atespaces: []string{"c"}},
		{Method: ateapipb.Control_CreateActor_FullMethodName, Atespaces: []string{"d", "e"}},
		{Method: ateapipb.Control_ListActors_FullMethodName, Atespaces: []string{"f"}},
		{Method: ateapipb.Control_ListWorkers_FullMethodName},
	}
	got := s.Calls()
	if len(got) != len(want) {
		t.Fatalf("Calls() = %v, want %v", got, want)
	}
	for i := range want {
		slices.Sort(got[i].Atespaces)
		if got[i].Method != want[i].Method || !slices.Equal(got[i].Atespaces, want[i].Atespaces) {
			t.Errorf("Calls()[%d] = %v, want %v", i, got[i], want[i])
		}
	}
}
