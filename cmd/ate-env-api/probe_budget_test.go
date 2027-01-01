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
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gke-labs/env-rl/internal/apiservice"
	"github.com/gke-labs/env-rl/internal/ate"
	"github.com/gke-labs/env-rl/internal/internaltest/fakecontrol"
	ateenvv1alpha "github.com/gke-labs/env-rl/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// TestAE51CheckProbeRunningBudget checks AE-51: DefaultProbeRunningBudget is 3s
// and checkProbeRunningBudget accepts positive durations and rejects <= 0.
func TestAE51CheckProbeRunningBudget(t *testing.T) {
	if apiservice.DefaultProbeRunningBudget != 3*time.Second {
		t.Fatalf("DefaultProbeRunningBudget = %s, want 3s", apiservice.DefaultProbeRunningBudget)
	}
	for _, tc := range []struct {
		name    string
		budget  time.Duration
		wantErr bool
	}{
		{name: "default 3s", budget: apiservice.DefaultProbeRunningBudget, wantErr: false},
		{name: "fast-fail 150ms", budget: 150 * time.Millisecond, wantErr: false},
		{name: "smallest positive 1ns", budget: time.Nanosecond, wantErr: false},
		{name: "zero rejected", budget: 0, wantErr: true},
		{name: "smallest negative -1ns", budget: -time.Nanosecond, wantErr: true},
		{name: "negative rejected", budget: -1 * time.Second, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkProbeRunningBudget(tc.budget)
			if (err != nil) != tc.wantErr {
				t.Fatalf("checkProbeRunningBudget(%s) error = %v, wantErr %v", tc.budget, err, tc.wantErr)
			}
			if tc.wantErr {
				msg := err.Error()
				if !strings.Contains(msg, "-probe-running-budget") || !strings.Contains(msg, "want a positive duration") {
					t.Errorf("checkProbeRunningBudget(%s) error = %q, want flag name and 'want a positive duration'", tc.budget, msg)
				}
			}
		})
	}
}

type unavailableProcessServer struct {
	ateenvv1alpha.UnimplementedProcessServiceServer
	calls atomic.Int32
}

func (s *unavailableProcessServer) GetProcess(context.Context, *ateenvv1alpha.GetProcessRequest) (*ateenvv1alpha.Process, error) {
	s.calls.Add(1)
	return nil, status.Error(codes.Unavailable, "guest down")
}

// TestAE51ProbeRunningBudgetFlag checks AE-51 through main(): -h shows the 3s
// default without internal criterion IDs, invalid/non-positive values exit
// before dialing the control plane, and -probe-running-budget=150ms wires
// through to Server.ProbeRunningBudget.
func TestAE51ProbeRunningBudgetFlag(t *testing.T) {
	if runAsMain() {
		return
	}

	// Verify -h output documents -probe-running-budget with default 3s,
	// exit behavior, and no internal criterion ID.
	helpCtx, helpCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer helpCancel()
	helpOut, _ := mainCommand(helpCtx, t, []string{"-h"}).CombinedOutput()
	helpText := string(helpOut)
	idx := strings.Index(helpText, "-probe-running-budget")
	if idx < 0 {
		t.Fatalf("-h output missing -probe-running-budget:\n%s", helpText)
	}
	// Check the flag's help section (up to the next flag line).
	section := helpText[idx:]
	if next := strings.Index(section[1:], "\n  -"); next > 0 {
		section = section[:next+1]
	}
	if !strings.Contains(section, "(default 3s)") {
		t.Errorf("-h section missing '(default 3s)':\n%s", section)
	}
	if !strings.Contains(section, "0 or less ends the process") {
		t.Errorf("-h section missing '0 or less ends the process':\n%s", section)
	}
	if strings.Contains(section, "AE-46") || strings.Contains(section, "AE-51") {
		t.Errorf("-h section must not cite internal criterion ID:\n%s", section)
	}

	// Non-positive and malformed values must exit before dialing the control plane.
	for _, tc := range []struct {
		flagVal string
		wantSub string
	}{
		{flagVal: "0", wantSub: "want a positive duration"},
		{flagVal: "-1s", wantSub: "want a positive duration"},
		{flagVal: "-1ns", wantSub: "want a positive duration"},
		{flagVal: "abc", wantSub: "invalid value"},
	} {
		out := exitMain(t, "-listen=127.0.0.1:0", "-probe-running-budget="+tc.flagVal)
		if !strings.Contains(out, "-probe-running-budget") || !strings.Contains(out, tc.wantSub) {
			t.Errorf("exitMain(-probe-running-budget=%s) = %q, want flag name and %q", tc.flagVal, out, tc.wantSub)
		}
	}

	// End-to-end wiring: -probe-running-budget=150ms bounds ProbeEnvironment
	// to 1 attempt and returns GUEST_PROBE_UNREACHABLE well before the 3s default.
	control := fakecontrol.New()
	if _, err := control.CreateActor(context.Background(), &ateapipb.CreateActorRequest{
		Actor: &ateapipb.Actor{Metadata: &ateapipb.ResourceMetadata{Atespace: ate.DefaultAtespace, Name: "fast-probe"}},
	}); err != nil {
		t.Fatalf("CreateActor: %v", err)
	}
	control.SetState("fast-probe", ateapipb.ActorState_ACTOR_STATE_RUNNING)
	controlAddr, stopControl, err := control.Serve()
	if err != nil {
		t.Fatalf("control.Serve: %v", err)
	}
	t.Cleanup(stopControl)

	stubGuest := &unavailableProcessServer{}
	guestSrv := grpc.NewServer()
	ateenvv1alpha.RegisterProcessServiceServer(guestSrv, stubGuest)
	guestLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen(guest): %v", err)
	}
	go func() { _ = guestSrv.Serve(guestLis) }()
	t.Cleanup(guestSrv.Stop)

	proc := startMain(t,
		"-listen=127.0.0.1:0",
		"-ateapi="+controlAddr,
		"-atenet="+guestLis.Addr().String(),
		"-probe-running-budget=150ms",
	)
	conn, err := grpc.NewClient(proc.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client := ateenvv1alpha.NewEnvironmentServiceClient(conn)

	start := time.Now()
	resp, err := client.ProbeEnvironment(t.Context(), &ateenvv1alpha.ProbeEnvironmentRequest{Id: "fast-probe"})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("ProbeEnvironment: %v", err)
	}
	if resp.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING {
		t.Errorf("status = %v, want RUNNING", resp.GetStatus())
	}
	if resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_UNREACHABLE {
		t.Errorf("guest = %v, want GUEST_PROBE_UNREACHABLE", resp.GetGuest())
	}
	if resp.GetGuestBootId() != "" {
		t.Errorf("guest_boot_id = %q, want empty", resp.GetGuestBootId())
	}
	if got := stubGuest.calls.Load(); got > 1 {
		t.Errorf("guest GetProcess calls = %d, want <= 1", got)
	}
	if elapsed >= 1*time.Second {
		t.Errorf("ProbeEnvironment elapsed = %s, want < 1s (budget=150ms, not 3s default)", elapsed)
	}
}
