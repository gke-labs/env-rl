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

package env_test

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/agent-substrate/env/clients/go"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
)

// mintVector is one case of proto/testdata/client-parity/mint_port_capability.json,
// which test_ca73_mint_port_capability_parity in the Python client reads too.
type mintVector struct {
	Name   string `json:"name"`
	Inputs struct {
		ID       string   `json:"id"`
		Atespace string   `json:"atespace"`
		Port     int      `json:"port"`
		TTL      *float64 `json:"ttl"`
	} `json:"inputs"`
	Reply struct {
		Capability string     `json:"capability"`
		ExpireTime int64      `json:"expire_time"`
		Code       codes.Code `json:"code"`
		Message    string     `json:"message"`
	} `json:"reply"`
	WantRequest mintRequest `json:"want_request"`
	GoOnly      *struct {
		Request struct {
			Atespace *string `json:"atespace"`
		} `json:"request"`
	} `json:"go_only"`
	Want struct {
		Capability string     `json:"capability"`
		ExpireTime int64      `json:"expire_time"`
		Error      string     `json:"error"`
		Code       codes.Code `json:"code"`
	} `json:"want"`
}

type mintRequest struct {
	ID       string `json:"id"`
	Atespace string `json:"atespace"`
	Port     int32  `json:"port"`
	TTL      *struct {
		Seconds int64 `json:"seconds"`
		Nanos   int32 `json:"nanos"`
	} `json:"ttl"`
}

// mintStub answers MintPortCapability with the reply of the current vector
// and keeps the requests it got.
type mintStub struct {
	ateenvv1alpha.UnimplementedEnvironmentServiceServer
	mu       sync.Mutex
	v        mintVector
	requests []*ateenvv1alpha.MintPortCapabilityRequest
}

func (s *mintStub) MintPortCapability(_ context.Context, req *ateenvv1alpha.MintPortCapabilityRequest) (*ateenvv1alpha.MintPortCapabilityResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = append(s.requests, req)
	if s.v.Reply.Code != codes.OK {
		return nil, status.Error(s.v.Reply.Code, s.v.Reply.Message)
	}
	return &ateenvv1alpha.MintPortCapabilityResponse{
		Capability: s.v.Reply.Capability,
		ExpireTime: timestamppb.New(time.Unix(s.v.Reply.ExpireTime, 0)),
	}, nil
}

// TestCA73MintPortCapability checks CA-73 for the Go client against a fake
// server scripted by mint_port_capability.json: MintPortCapability sends the
// id, the atespace as given, the port and the ttl (unset for zero, else as
// given), returns the capability and its expiry, and maps PermissionDenied,
// FailedPrecondition and InvalidArgument (a fractional or sub-60 s ttl) to
// the client's sentinels. An Unimplemented answer keeps its code and wraps
// no sentinel. The mint_port_capability span names the environment and
// carries no capability MAC (CA-77).
func TestCA73MintPortCapability(t *testing.T) {
	var vectors []mintVector
	readJSON(t, "mint_port_capability.json", &vectors)

	stub := &mintStub{}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	ateenvv1alpha.RegisterEnvironmentServiceServer(gs, stub)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	rec := tracetest.NewSpanRecorder()
	c, err := env.NewClient(env.ClientOptions{
		Endpoint:       lis.Addr().String(),
		TracerProvider: sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })

	sentinels := map[string]error{
		"invalid_argument":    env.ErrInvalidArgument,
		"permission_denied":   env.ErrPermissionDenied,
		"failed_precondition": env.ErrFailedPrecondition,
	}
	for _, v := range vectors {
		t.Run(v.Name, func(t *testing.T) {
			stub.mu.Lock()
			stub.v = v
			stub.requests = nil
			stub.mu.Unlock()
			var ttl time.Duration
			if v.Inputs.TTL != nil {
				ttl = time.Duration(*v.Inputs.TTL * float64(time.Second))
			}
			spansBefore := len(rec.Ended())

			capability, expiry, err := c.MintPortCapability(t.Context(), v.Inputs.Atespace, v.Inputs.ID, v.Inputs.Port, ttl)

			stub.mu.Lock()
			requests := stub.requests
			stub.mu.Unlock()
			if len(requests) != 1 {
				t.Fatalf("sent %d requests, want 1", len(requests))
			}
			want := v.WantRequest
			if v.GoOnly != nil && v.GoOnly.Request.Atespace != nil {
				want.Atespace = *v.GoOnly.Request.Atespace
			}
			got := requests[0]
			if got.GetId() != want.ID || got.GetAtespace() != want.Atespace || got.GetPort() != want.Port {
				t.Errorf("request (id, atespace, port) = (%q, %q, %d), want (%q, %q, %d)",
					got.GetId(), got.GetAtespace(), got.GetPort(), want.ID, want.Atespace, want.Port)
			}
			switch {
			case want.TTL == nil && got.TimeToLive != nil:
				t.Errorf("time_to_live = %v, want unset", got.GetTimeToLive())
			case want.TTL != nil && (got.GetTimeToLive().GetSeconds() != want.TTL.Seconds || got.GetTimeToLive().GetNanos() != want.TTL.Nanos):
				t.Errorf("time_to_live = %v, want %d s %d ns", got.GetTimeToLive(), want.TTL.Seconds, want.TTL.Nanos)
			}

			switch v.Want.Error {
			case "":
				if err != nil {
					t.Fatalf("MintPortCapability: %v", err)
				}
				if capability != v.Want.Capability || !expiry.Equal(time.Unix(v.Want.ExpireTime, 0)) {
					t.Errorf("MintPortCapability = (%q, %v), want (%q, %v)", capability, expiry, v.Want.Capability, time.Unix(v.Want.ExpireTime, 0))
				}
			case "rpc":
				if status.Code(err) != v.Want.Code {
					t.Errorf("err = %v, want code %v", err, v.Want.Code)
				}
				for _, s := range sentinels {
					if errors.Is(err, s) {
						t.Errorf("err = %v wraps %v, want no sentinel", err, s)
					}
				}
			default:
				if s := sentinels[v.Want.Error]; !errors.Is(err, s) {
					t.Errorf("err = %v, want it to wrap %v", err, s)
				}
			}

			var span sdktrace.ReadOnlySpan
			for _, s := range rec.Ended()[spansBefore:] {
				if s.Name() == env.DefaultTraceServiceName+".mint_port_capability" {
					span = s
				}
			}
			if span == nil {
				t.Fatal("no mint_port_capability span")
			}
			a := attrs(span)
			if a["ate.actor.name"].AsString() != v.Inputs.ID {
				t.Errorf("ate.actor.name = %q, want %q", a["ate.actor.name"].AsString(), v.Inputs.ID)
			}
			if got, ok := a["ate.atespace"]; v.Inputs.Atespace == "" && ok || v.Inputs.Atespace != "" && got.AsString() != v.Inputs.Atespace {
				t.Errorf("ate.atespace = %v (recorded %v), want %q, absent when empty", got.AsString(), ok, v.Inputs.Atespace)
			}
			if v.Reply.Capability == "" {
				return
			}
			mac := v.Reply.Capability[strings.LastIndex(v.Reply.Capability, ".")+1:]
			for k, val := range a {
				if strings.Contains(val.Emit(), mac) {
					t.Errorf("span attribute %s carries the capability's MAC", k)
				}
			}
			for _, ev := range span.Events() {
				for _, kv := range ev.Attributes {
					if strings.Contains(kv.Value.Emit(), mac) {
						t.Errorf("span event %s carries the capability's MAC", ev.Name)
					}
				}
			}
			if strings.Contains(span.Status().Description, mac) {
				t.Error("span status carries the capability's MAC")
			}
		})
	}
}
