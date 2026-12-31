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

package process

import (
	"context"
	"encoding/hex"
	"testing"

	ateenvv1alpha "github.com/gke-labs/env-rl/proto/ateenv/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func getBootIDTrailer(t *testing.T, client ateenvv1alpha.ProcessServiceClient, processID string, wantCode codes.Code) string {
	t.Helper()
	var trailer metadata.MD
	_, err := client.GetProcess(context.Background(), &ateenvv1alpha.GetProcessRequest{ProcessId: processID}, grpc.Trailer(&trailer))
	if got := status.Code(err); got != wantCode {
		t.Fatalf("GetProcess(%q): code = %v (%v), want %v", processID, got, err, wantCode)
	}
	vals := trailer.Get(guestBootIDHeader)
	if len(vals) != 1 {
		t.Fatalf("GetProcess(%q): %s trailer = %v, want 1 value", processID, guestBootIDHeader, vals)
	}
	if caps := trailer.Get("x-ate-env-guest-caps"); len(caps) == 0 {
		t.Errorf("GetProcess(%q): x-ate-env-guest-caps trailer missing alongside boot id", processID)
	}
	id := vals[0]
	raw, err := hex.DecodeString(id)
	if err != nil || len(raw) != 16 || len(id) != 32 {
		t.Fatalf("GetProcess(%q): boot id %q is not 16 random bytes in hex", processID, id)
	}
	return id
}

// TestAE27GuestBootIDTrailer checks AE-27: ate-env-guest picks a 16-byte hex
// boot ID at start and sets it as the x-ate-env-guest-boot-id trailer of every
// GetProcess response, errors included, keeping the same value across calls.
func TestAE27GuestBootIDTrailer(t *testing.T) {
	client := setupTestServer(t)

	// NotFound (the wake probe path).
	notFoundID := getBootIDTrailer(t, client, "ate-env-wake-probe", codes.NotFound)

	// InvalidArgument (empty process_id).
	invalidArgID := getBootIDTrailer(t, client, "", codes.InvalidArgument)
	if invalidArgID != notFoundID {
		t.Errorf("InvalidArgument boot id = %q, want %q", invalidArgID, notFoundID)
	}

	// OK (a real process).
	proc := start(t, client, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}})
	okID := getBootIDTrailer(t, client, proc.GetProcessId(), codes.OK)
	if okID != notFoundID {
		t.Errorf("OK boot id = %q, want %q", okID, notFoundID)
	}

	// Repeated call keeps the same value.
	againID := getBootIDTrailer(t, client, "missing-2", codes.NotFound)
	if againID != notFoundID {
		t.Errorf("repeated GetProcess boot id = %q, want %q", againID, notFoundID)
	}
}

// TestAE27GuestBootIDDiffersAcrossServers checks AE-27: two guest servers pick
// different boot IDs.
func TestAE27GuestBootIDDiffersAcrossServers(t *testing.T) {
	client1 := setupTestServer(t)
	client2 := setupTestServer(t)

	id1 := getBootIDTrailer(t, client1, "ate-env-wake-probe", codes.NotFound)
	id2 := getBootIDTrailer(t, client2, "ate-env-wake-probe", codes.NotFound)
	if id1 == id2 {
		t.Fatalf("two guest servers picked the same boot id %q", id1)
	}
}
