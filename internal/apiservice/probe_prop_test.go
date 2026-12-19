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
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	"github.com/agent-substrate/env/internal/internaltest/synctestrapid"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"pgregory.net/rapid"
)

const (
	propProbeDefaultChecks = 1000
	propProbeDefaultBudget = 3 * time.Second
	// Characterization (probe.go:40-41): AE-26 requires backed-off retries
	// within ProbeRunningBudget; the 200 ms initial and 500 ms max durations
	// are internal constants mirrored here.
	propProbeInitialBackoff   = 200 * time.Millisecond
	propProbeMaxBackoff       = 500 * time.Millisecond
	propProbeProcessID        = "ate-env-wake-probe"
	propProbeBootIDHeader     = "x-ate-env-guest-boot-id"
	propProbeDefaultAtespace  = "ate-env"
	propProbeRejectedCertText = "remote error: tls: bad certificate"
	propProbeMaxLoopSteps     = 8
)

// Retryable Unavailable messages including near-miss TLS strings that
// routertls.RejectedCertificate must NOT misclassify as client-cert rejections.
var probeUnavailableMsgs = []string{
	"guest unavailable",
	"local error: tls: bad certificate",
	"x509: bad certificate",
	"tls: handshake failure",
}

type probeReadErrSpec struct {
	name      string
	makeErr   func() error
	wantCode  codes.Code
	transient bool
	isCtxLike bool
}

// Explicit expected control-plane error table, independent of toGRPCError and
// transientControlPlaneError.
var probeReadErrTable = []probeReadErrSpec{
	{
		name:      "not_found",
		makeErr:   func() error { return status.Error(codes.NotFound, "actor not found") },
		wantCode:  codes.NotFound,
		transient: false,
	},
	{
		name:      "unavailable",
		makeErr:   func() error { return status.Error(codes.Unavailable, "control plane unavailable") },
		wantCode:  codes.Unavailable,
		transient: true,
	},
	{
		name:      "deadline_exceeded",
		makeErr:   func() error { return status.Error(codes.DeadlineExceeded, "control plane deadline") },
		wantCode:  codes.DeadlineExceeded,
		transient: true,
		isCtxLike: true,
	},
	{
		name:      "resource_exhausted",
		makeErr:   func() error { return status.Error(codes.ResourceExhausted, "control plane quota") },
		wantCode:  codes.ResourceExhausted,
		transient: true,
	},
	{
		name:      "permission_denied",
		makeErr:   func() error { return status.Error(codes.PermissionDenied, "permission denied") },
		wantCode:  codes.PermissionDenied,
		transient: false,
	},
	{
		name:      "invalid_argument",
		makeErr:   func() error { return status.Error(codes.InvalidArgument, "invalid argument") },
		wantCode:  codes.InvalidArgument,
		transient: false,
	},
	{
		name:      "failed_precondition",
		makeErr:   func() error { return status.Error(codes.FailedPrecondition, "failed precondition") },
		wantCode:  codes.FailedPrecondition,
		transient: false,
	},
	{
		name:      "internal",
		makeErr:   func() error { return status.Error(codes.Internal, "internal failure") },
		wantCode:  codes.Internal,
		transient: false,
	},
	{
		name:      "unauthenticated",
		makeErr:   func() error { return status.Error(codes.Unauthenticated, "unauthenticated") },
		wantCode:  codes.Unauthenticated,
		transient: false,
	},
	{
		name:      "aborted",
		makeErr:   func() error { return status.Error(codes.Aborted, "aborted") },
		wantCode:  codes.Aborted,
		transient: false,
	},
	{
		name:      "canceled",
		makeErr:   func() error { return status.Error(codes.Canceled, "control plane canceled") },
		wantCode:  codes.Canceled,
		transient: false,
		isCtxLike: true,
	},
	{
		name:      "already_exists",
		makeErr:   func() error { return status.Error(codes.AlreadyExists, "already exists") },
		wantCode:  codes.AlreadyExists,
		transient: false,
	},
	{
		name:      "out_of_range",
		makeErr:   func() error { return status.Error(codes.OutOfRange, "out of range") },
		wantCode:  codes.OutOfRange,
		transient: false,
	},
	{
		name:      "unimplemented",
		makeErr:   func() error { return status.Error(codes.Unimplemented, "unimplemented") },
		wantCode:  codes.Unimplemented,
		transient: false,
	},
	{
		name:      "data_loss",
		makeErr:   func() error { return status.Error(codes.DataLoss, "data loss") },
		wantCode:  codes.DataLoss,
		transient: false,
	},
	{
		name:      "unknown",
		makeErr:   func() error { return status.Error(codes.Unknown, "unknown failure") },
		wantCode:  codes.Internal,
		transient: false,
	},
	{
		name:      "plain_error",
		makeErr:   func() error { return errors.New("plain transport error") },
		wantCode:  codes.Internal,
		transient: false,
	},
	{
		name:      "wrapped_ctx_canceled",
		makeErr:   func() error { return fmt.Errorf("read aborted: %w", context.Canceled) },
		wantCode:  codes.Internal,
		transient: false,
		isCtxLike: true,
	},
	{
		name:      "wrapped_ctx_deadline",
		makeErr:   func() error { return fmt.Errorf("read timed out: %w", context.DeadlineExceeded) },
		wantCode:  codes.Internal,
		transient: false,
		isCtxLike: true,
	},
	{
		name:      "wrapped_ate_not_found",
		makeErr:   func() error { return fmt.Errorf("missing: %w", ate.ErrNotFound) },
		wantCode:  codes.NotFound,
		transient: false,
	},
}

var probeTransientReadErrs = []probeReadErrSpec{
	probeReadErrTable[1], // Unavailable
	probeReadErrTable[2], // DeadlineExceeded
	probeReadErrTable[3], // ResourceExhausted
}

var probeNonTransientReadErrs = func() []probeReadErrSpec {
	var out []probeReadErrSpec
	for _, spec := range probeReadErrTable {
		if !spec.transient {
			out = append(out, spec)
		}
	}
	return out
}()

var probeNonCtxNonTransientReadErrs = func() []probeReadErrSpec {
	var out []probeReadErrSpec
	for _, spec := range probeReadErrTable {
		if !spec.transient && !spec.isCtxLike {
			out = append(out, spec)
		}
	}
	return out
}()

var probeNonOKReachableCodes = []codes.Code{
	codes.NotFound,
	codes.InvalidArgument,
	codes.AlreadyExists,
	codes.PermissionDenied,
	codes.ResourceExhausted,
	codes.FailedPrecondition,
	codes.Aborted,
	codes.OutOfRange,
	codes.Unimplemented,
	codes.Internal,
	codes.DataLoss,
	codes.Unauthenticated,
	codes.Unknown,
}

var probeReachableCodes = append([]codes.Code{codes.OK}, probeNonOKReachableCodes...)

// propExpectedActorInfo computes expected status, crash_reason, and uid
// independently of ActorStatusToEnvStatus, actorCrashReason, and probeActorInfo.
// Keeping the snapshot-generation and local-only rule inline ensures the
// property tests verify the AE-23/AE-24 contract directly rather than sharing
// production helpers.
func propExpectedActorInfo(actor *ateapipb.Actor) (ateenvv1alpha.EnvironmentStatus, string, string) {
	if actor == nil {
		return ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_UNSPECIFIED, "", ""
	}
	var uid string
	if actor.Metadata != nil {
		uid = actor.Metadata.Uid
	}
	st := actor.Status
	if st == nil {
		return ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_UNSPECIFIED, "", uid
	}
	var crash string
	if st.State == ateapipb.ActorState_ACTOR_STATE_CRASHED && st.Crash != nil {
		crash = st.Crash.Message
	}
	switch st.State {
	case ateapipb.ActorState_ACTOR_STATE_RESUMING:
		return ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RESUMING, crash, uid
	case ateapipb.ActorState_ACTOR_STATE_RUNNING:
		return ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING, crash, uid
	case ateapipb.ActorState_ACTOR_STATE_SUSPENDING:
		return ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDING, crash, uid
	case ateapipb.ActorState_ACTOR_STATE_SUSPENDED:
		var latest *ateapipb.Snapshot
		for _, snap := range st.Snapshots {
			if snap == nil {
				continue
			}
			// Characterization (server.go:1423): strict '>' keeps the first
			// snapshot when multiple snapshots share the same generation.
			if latest == nil || snap.Generation > latest.Generation {
				latest = snap
			}
		}
		if latest != nil && latest.Locality != "" {
			completed := latest.DurableSnapshot != nil &&
				latest.DurableSnapshot.State == ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
			if !completed {
				return ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_PAUSED, crash, uid
			}
		}
		return ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED, crash, uid
	case ateapipb.ActorState_ACTOR_STATE_CRASHED:
		return ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_CRASHED, crash, uid
	case ateapipb.ActorState_ACTOR_STATE_DELETING:
		return ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_DELETING, crash, uid
	default:
		return ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_UNSPECIFIED, crash, uid
	}
}

// propExpectedBootID validates raw trailer values using encoding/hex rather
// than calling validGuestBootID.
func propExpectedBootID(vals []string) string {
	if len(vals) != 1 || len(vals[0]) != 32 {
		return ""
	}
	if _, err := hex.DecodeString(vals[0]); err != nil {
		return ""
	}
	return vals[0]
}

// drawHex32 draws 16 bytes in two rapid draws and encodes them with
// encoding/hex so counterexamples stay compact during shrinking.
func drawHex32(rt *rapid.T, caseMode int, label string) string {
	var b [16]byte
	binary.BigEndian.PutUint64(b[0:8], rapid.Uint64().Draw(rt, label+"_hi"))
	binary.BigEndian.PutUint64(b[8:16], rapid.Uint64().Draw(rt, label+"_lo"))
	s := hex.EncodeToString(b[:])
	switch caseMode {
	case 0:
		return s
	case 1:
		return strings.ToUpper(s)
	default:
		mask := rapid.Uint32().Draw(rt, label+"_case")
		buf := []byte(s)
		for i := range buf {
			if buf[i] >= 'a' && buf[i] <= 'f' && (mask&(1<<uint(i))) != 0 {
				buf[i] -= 'a' - 'A'
			}
		}
		return string(buf)
	}
}

func drawCrashMessage(rt *rapid.T, label string) *ateapipb.ActorCrash {
	switch rapid.IntRange(0, 5).Draw(rt, label) {
	case 0:
		return nil
	case 1:
		return &ateapipb.ActorCrash{Message: ""}
	case 2:
		return &ateapipb.ActorCrash{Message: "OOMKilled"}
	case 3:
		return &ateapipb.ActorCrash{Message: "restore failed\nline 2"}
	case 4:
		return &ateapipb.ActorCrash{Message: "crash-utf8-λ"}
	default:
		return &ateapipb.ActorCrash{Message: rapid.StringN(0, 64, 64).Draw(rt, label+"_str")}
	}
}

func drawNonEmptyCrashMessage(rt *rapid.T, label string) *ateapipb.ActorCrash {
	switch rapid.IntRange(0, 3).Draw(rt, label) {
	case 0:
		return &ateapipb.ActorCrash{Message: "OOMKilled"}
	case 1:
		return &ateapipb.ActorCrash{Message: "restore failed\nline 2"}
	case 2:
		return &ateapipb.ActorCrash{Message: "crash-utf8-λ"}
	default:
		return &ateapipb.ActorCrash{Message: rapid.StringN(1, 48, 48).Draw(rt, label+"_str")}
	}
}

func drawDurableSnapshot(rt *rapid.T, label string) *ateapipb.SnapshotStorage {
	switch rapid.IntRange(0, 4).Draw(rt, label) {
	case 0:
		return nil
	case 1:
		return &ateapipb.SnapshotStorage{State: ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_UNSPECIFIED}
	case 2:
		return &ateapipb.SnapshotStorage{State: ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING}
	case 3:
		return &ateapipb.SnapshotStorage{State: ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED}
	default:
		// Non-completed/unknown storage state (e.g. a future FAILED state).
		return &ateapipb.SnapshotStorage{State: ateapipb.SnapshotStorageState(3)}
	}
}

func makeSnap(gen int32, localOnly bool, rt *rapid.T, label string) *ateapipb.Snapshot {
	if localOnly {
		var ds *ateapipb.SnapshotStorage
		switch rapid.IntRange(0, 3).Draw(rt, label+"_lo_ds") {
		case 0:
			ds = nil
		case 1:
			ds = &ateapipb.SnapshotStorage{State: ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_UNSPECIFIED}
		case 2:
			ds = &ateapipb.SnapshotStorage{State: ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING}
		default:
			ds = &ateapipb.SnapshotStorage{State: ateapipb.SnapshotStorageState(3)}
		}
		return &ateapipb.Snapshot{
			Generation:      gen,
			Locality:        "node-a",
			DurableSnapshot: ds,
		}
	}
	if rapid.Bool().Draw(rt, label+"_dur_compl") {
		return &ateapipb.Snapshot{
			Generation: gen,
			Locality:   "node-b",
			DurableSnapshot: &ateapipb.SnapshotStorage{
				State: ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED,
			},
		}
	}
	return &ateapipb.Snapshot{
		Generation:      gen,
		Locality:        "",
		DurableSnapshot: drawDurableSnapshot(rt, label+"_dur_ds"),
	}
}

// drawSuspendedSnapshots generates descending-opposing, ascending-opposing,
// single-element, tied-opposing, unsorted, nil, and empty snapshot slices with
// optional nil elements and all storage states. Trivial nil/empty cases sit in
// the middle of the range so rapid's edge bias exercises rich shapes heavily.
func drawSuspendedSnapshots(rt *rapid.T, label string) []*ateapipb.Snapshot {
	switch rapid.IntRange(0, 6).Draw(rt, label+"_shape") {
	case 0:
		// Descending generations with opposing local-only flags so taking the
		// last element instead of the highest generation flips PAUSED/SUSPENDED.
		highLocal := rapid.Bool().Draw(rt, label+"_desc_hi")
		highGen := int32(rapid.IntRange(2, 5).Draw(rt, label+"_desc_g"))
		lowGen := int32(rapid.IntRange(0, int(highGen)-1).Draw(rt, label+"_desc_lo"))
		snaps := []*ateapipb.Snapshot{
			makeSnap(highGen, highLocal, rt, label+"_d0"),
			makeSnap(lowGen, !highLocal, rt, label+"_d1"),
		}
		if rapid.Bool().Draw(rt, label+"_desc_nil") {
			snaps = append(snaps, nil)
		}
		return snaps
	case 1:
		// Ascending generations with opposing local-only flags so taking the
		// first element instead of the highest generation flips PAUSED/SUSPENDED.
		highLocal := rapid.Bool().Draw(rt, label+"_asc_hi")
		highGen := int32(rapid.IntRange(2, 5).Draw(rt, label+"_asc_g"))
		lowGen := int32(rapid.IntRange(0, int(highGen)-1).Draw(rt, label+"_asc_lo"))
		snaps := []*ateapipb.Snapshot{
			makeSnap(lowGen, !highLocal, rt, label+"_a0"),
			makeSnap(highGen, highLocal, rt, label+"_a1"),
		}
		if rapid.Bool().Draw(rt, label+"_asc_nil") {
			snaps = append([]*ateapipb.Snapshot{nil}, snaps...)
		}
		return snaps
	case 2:
		// Single element (nil or non-nil).
		if rapid.IntRange(0, 3).Draw(rt, label+"_one_nil") == 1 {
			return []*ateapipb.Snapshot{nil}
		}
		gen := int32(rapid.IntRange(0, 5).Draw(rt, label+"_one_g"))
		loc := ""
		if rapid.Bool().Draw(rt, label+"_one_loc") {
			loc = "node-a"
		}
		return []*ateapipb.Snapshot{{
			Generation:      gen,
			Locality:        loc,
			DurableSnapshot: drawDurableSnapshot(rt, label+"_one_ds"),
		}}
	case 3:
		return nil
	case 4:
		// Tied generations with opposing local-only flags so >= vs > flips.
		firstLocal := rapid.Bool().Draw(rt, label+"_tie_first")
		gen := int32(rapid.IntRange(1, 5).Draw(rt, label+"_tie_g"))
		return []*ateapipb.Snapshot{
			makeSnap(gen, firstLocal, rt, label+"_t0"),
			makeSnap(gen, !firstLocal, rt, label+"_t1"),
		}
	case 5:
		return []*ateapipb.Snapshot{}
	default:
		// Arbitrary unsorted slice of length 2..4 with optional nil elements.
		n := rapid.IntRange(2, 4).Draw(rt, label+"_n")
		snaps := make([]*ateapipb.Snapshot, n)
		for i := range n {
			if rapid.IntRange(0, 4).Draw(rt, label+"_enil") == 2 {
				continue
			}
			gen := int32(rapid.IntRange(0, 5).Draw(rt, label+"_eg"))
			loc := ""
			if rapid.Bool().Draw(rt, label+"_eloc") {
				loc = "node-a"
			}
			snaps[i] = &ateapipb.Snapshot{
				Generation:      gen,
				Locality:        loc,
				DurableSnapshot: drawDurableSnapshot(rt, label+"_eds"),
			}
		}
		return snaps
	}
}

func drawActorMetadata(rt *rapid.T, uid, label string) *ateapipb.ResourceMetadata {
	if uid == "" && rapid.IntRange(0, 3).Draw(rt, label+"_nil_meta") == 1 {
		return nil
	}
	return &ateapipb.ResourceMetadata{Uid: uid}
}

func drawNonRunningActor(rt *rapid.T, uid, label string) *ateapipb.Actor {
	// Keep nil Actor and nil Status in the middle of the range so rapid's
	// bias toward 0 and max exercises SUSPENDED/CRASHED/DELETING heavily.
	kind := rapid.IntRange(0, 10).Draw(rt, label+"_kind")
	if kind == 5 {
		return nil // nil Actor -> UNSPECIFIED, empty uid and crash_reason
	}
	actor := &ateapipb.Actor{
		Metadata: drawActorMetadata(rt, uid, label),
	}
	if kind == 6 {
		return actor // nil Status -> UNSPECIFIED
	}
	st := &ateapipb.ActorStatus{
		Crash: drawCrashMessage(rt, label+"_crash"),
	}
	switch kind {
	case 0, 1:
		st.State = ateapipb.ActorState_ACTOR_STATE_SUSPENDED
		st.Snapshots = drawSuspendedSnapshots(rt, label+"_snaps")
	case 2:
		st.State = ateapipb.ActorState_ACTOR_STATE_CRASHED
	case 3:
		st.State = ateapipb.ActorState_ACTOR_STATE_DELETING
	case 4:
		st.State = ateapipb.ActorState_ACTOR_STATE_RESUMING
	case 7:
		st.State = ateapipb.ActorState_ACTOR_STATE_SUSPENDING
	case 8:
		st.State = ateapipb.ActorState_ACTOR_STATE_REVERTING
	case 9:
		st.State = ateapipb.ActorState_ACTOR_STATE_UNSPECIFIED
	default:
		unknowns := []ateapipb.ActorState{
			ateapipb.ActorState(-1),
			ateapipb.ActorState(42),
			ateapipb.ActorState(999),
		}
		st.State = unknowns[rapid.IntRange(0, len(unknowns)-1).Draw(rt, label+"_unk")]
	}
	actor.Status = st
	return actor
}

func drawRunningActor(rt *rapid.T, uid, label string) *ateapipb.Actor {
	return &ateapipb.Actor{
		Metadata: drawActorMetadata(rt, uid, label),
		Status: &ateapipb.ActorStatus{
			State: ateapipb.ActorState_ACTOR_STATE_RUNNING,
			Crash: drawCrashMessage(rt, label+"_crash"),
		},
	}
}

func drawBootIDTrailer(rt *rapid.T, label string, heavyBoundary bool) (metadata.MD, []string) {
	boundaryBad := []byte{'/', ':', '@', 'G', '`', 'g'}
	otherBad := []byte{'z', 'Z', '-', '_', '!', '~'}

	var bucket int
	if heavyBoundary {
		p := rapid.IntRange(0, 99).Draw(rt, label+"_p")
		switch {
		case p < 15:
			bucket = 1 // exact ASCII off-by-one boundary char (boosted near 0)
		case p < 45:
			bucket = 0 // valid lower/upper/mixed
		default:
			bucket = 2 + (p-45)%15 // remaining 15 shapes
		}
	} else {
		bucket = rapid.IntRange(0, 17).Draw(rt, label+"_kind")
	}

	switch bucket {
	case 0:
		caseMode := rapid.IntRange(0, 2).Draw(rt, label+"_cm")
		v := drawHex32(rt, caseMode, label+"_val")
		return metadata.Pairs(propProbeBootIDHeader, v), []string{v}
	case 1:
		buf := []byte(drawHex32(rt, 2, label+"_bnd"))
		// Explicitly boost positions 0 and 31 alongside interior positions.
		var pos int
		switch rapid.IntRange(0, 5).Draw(rt, label+"_pos_mode") {
		case 1:
			pos = 0
		case 2:
			pos = 31
		default:
			pos = rapid.IntRange(1, 30).Draw(rt, label+"_pos")
		}
		buf[pos] = boundaryBad[rapid.IntRange(0, len(boundaryBad)-1).Draw(rt, label+"_ch")]
		v := string(buf)
		return metadata.Pairs(propProbeBootIDHeader, v), []string{v}
	case 2:
		return nil, nil
	case 3:
		return metadata.MD{}, nil
	case 4:
		// Key present with an empty value slice.
		return metadata.MD{propProbeBootIDHeader: {}}, []string{}
	case 5:
		return metadata.Pairs("x-other-trailer", drawHex32(rt, 0, label+"_other")), nil
	case 6:
		return metadata.Pairs(propProbeBootIDHeader, ""), []string{""}
	case 7:
		v := drawHex32(rt, 2, label+"_31")[:31]
		return metadata.Pairs(propProbeBootIDHeader, v), []string{v}
	case 8:
		v := drawHex32(rt, 2, label+"_33") + "a"
		return metadata.Pairs(propProbeBootIDHeader, v), []string{v}
	case 9:
		buf := []byte(drawHex32(rt, 2, label+"_oth"))
		pos := rapid.IntRange(0, 31).Draw(rt, label+"_opos")
		buf[pos] = otherBad[rapid.IntRange(0, len(otherBad)-1).Draw(rt, label+"_och")]
		v := string(buf)
		return metadata.Pairs(propProbeBootIDHeader, v), []string{v}
	case 10:
		v := drawHex32(rt, 0, label+"_ws")
		switch rapid.IntRange(0, 2).Draw(rt, label+"_wsk") {
		case 0:
			v = " " + v
		case 1:
			v = v + "\t"
		default:
			v = v[:31] + " "
		}
		return metadata.Pairs(propProbeBootIDHeader, v), []string{v}
	case 11:
		n := rapid.IntRange(1024, 4096).Draw(rt, label+"_big")
		v := strings.Repeat("a", n)
		return metadata.Pairs(propProbeBootIDHeader, v), []string{v}
	case 12:
		// Multi-byte UTF-8: either 32 bytes (with a 2-byte rune) or 32 runes (33 bytes).
		base := drawHex32(rt, 0, label+"_mb")
		var v string
		if rapid.Bool().Draw(rt, label+"_mb32b") {
			v = base[:30] + "λ"
		} else {
			v = base[:31] + "λ"
		}
		return metadata.Pairs(propProbeBootIDHeader, v), []string{v}
	case 13:
		buf := []byte(drawHex32(rt, 0, label+"_utf8"))
		buf[rapid.IntRange(0, 31).Draw(rt, label+"_upos")] = 0xff
		v := string(buf)
		return metadata.Pairs(propProbeBootIDHeader, v), []string{v}
	case 14:
		v1 := drawHex32(rt, 0, label+"_m1")
		v2 := v1
		if rapid.Bool().Draw(rt, label+"_mdiff") {
			v2 = drawHex32(rt, 1, label+"_m2")
		}
		return metadata.Pairs(propProbeBootIDHeader, v1, propProbeBootIDHeader, v2), []string{v1, v2}
	case 15:
		v1 := drawHex32(rt, 0, label+"_vi")
		return metadata.Pairs(propProbeBootIDHeader, v1, propProbeBootIDHeader, "not-hex"), []string{v1, "not-hex"}
	case 16:
		// Reversed [invalid, valid] multi-value trailer.
		v2 := drawHex32(rt, 0, label+"_iv")
		return metadata.Pairs(propProbeBootIDHeader, "not-hex", propProbeBootIDHeader, v2), []string{"not-hex", v2}
	default:
		// Additional valid mixed-case draw when heavyBoundary is false.
		v := drawHex32(rt, 2, label+"_vdef")
		return metadata.Pairs(propProbeBootIDHeader, v), []string{v}
	}
}

func drawAtespaceAndID(rt *rapid.T) (atespace, wantAtespace, id string) {
	atespaces := []string{"", "team-a", "ns-2"}
	ids := []string{"env-1", "env-2", "probe-box"}
	atespace = atespaces[rapid.IntRange(0, len(atespaces)-1).Draw(rt, "atespace")]
	wantAtespace = atespace
	if wantAtespace == "" {
		wantAtespace = propProbeDefaultAtespace
	}
	id = ids[rapid.IntRange(0, len(ids)-1).Draw(rt, "id")]
	return atespace, wantAtespace, id
}

// TestPropProbeValidationAndMapping verifies AE-23, AE-24, and AE-25 routerConn
// passthrough: request validation, default atespace, all 20 control-plane error
// mappings, non-RUNNING actor mapping (including nil Actor, nil Metadata, and
// unsorted/descending/tied snapshots), parity with GetEnvironment, and
// routerConn dial failure passthrough (including RouterPoolSize > 1).
func TestPropProbeValidationAndMapping(t *testing.T) {
	setDefaultRapidChecks(t, propProbeDefaultChecks)
	rapid.Check(t, checkProbeValidationAndMapping)
}

func checkProbeValidationAndMapping(rt *rapid.T) {
	const (
		modeNonRunning = iota
		modeInitialReadErr
		modeMissingID
		modeRouterConnErr
	)
	// Place trivial modeMissingID in the middle of the range so rapid's bias
	// toward 0 and max exercises non-RUNNING actors, read errors, and router
	// dial failures instead of starving them.
	var mode int
	p := rapid.IntRange(0, 99).Draw(rt, "mode_p")
	switch {
	case p < 35:
		mode = modeNonRunning
	case p < 44:
		mode = modeMissingID
	case p < 74:
		mode = modeInitialReadErr
	default:
		mode = modeRouterConnErr
	}

	atespace, wantAtespace, id := drawAtespaceAndID(rt)
	uids := []string{"", "uid-1", "uid-2"}
	uid := uids[rapid.IntRange(0, len(uids)-1).Draw(rt, "uid")]

	var (
		gotAtespace string
		gotName     string
	)
	ctrlWrap := &probeControlWrapper{}
	guest := &probeGuestInterceptor{}

	srv, _, err := newProbeTestServer(guest, ctrlWrap)
	if err != nil {
		rt.Fatalf("newProbeTestServer: %v", err)
	}
	defer srv.Close()

	ctx := context.Background()

	switch mode {
	case modeMissingID:
		var req *ateenvv1alpha.ProbeEnvironmentRequest
		if rapid.Bool().Draw(rt, "non_nil_req") {
			req = &ateenvv1alpha.ProbeEnvironmentRequest{Id: "", Atespace: atespace}
		}
		resp, err := srv.ProbeEnvironment(ctx, req)
		if resp != nil || status.Code(err) != codes.InvalidArgument {
			rt.Fatalf("missing id: got (%+v, %v), want (nil, InvalidArgument)", resp, err)
		}
		if ctrlWrap.getCalls != 0 || guest.calls != 0 {
			rt.Fatalf("missing id: calls get=%d guest=%d, want 0/0", ctrlWrap.getCalls, guest.calls)
		}

	case modeInitialReadErr:
		spec := probeReadErrTable[rapid.IntRange(0, len(probeReadErrTable)-1).Draw(rt, "read_err")]
		ctrlWrap.onGet = func(_ context.Context, _ int, req *ateapipb.GetActorRequest) (*ateapipb.Actor, error, bool) {
			gotAtespace = req.GetActor().GetAtespace()
			gotName = req.GetActor().GetName()
			return nil, spec.makeErr(), true
		}
		resp, err := srv.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: id, Atespace: atespace})
		if ctrlWrap.getCalls != 1 || guest.calls != 0 {
			rt.Fatalf("initial read err %s: calls get=%d guest=%d, want 1/0", spec.name, ctrlWrap.getCalls, guest.calls)
		}
		if gotAtespace != wantAtespace || gotName != id {
			rt.Fatalf("initial read err %s: ref=(%q,%q), want (%q,%q)", spec.name, gotAtespace, gotName, wantAtespace, id)
		}
		if resp != nil || status.Code(err) != spec.wantCode {
			rt.Fatalf("initial read err %s: got (%+v, %v), want code %v", spec.name, resp, err, spec.wantCode)
		}

	case modeNonRunning:
		actor := drawNonRunningActor(rt, uid, "actor")
		wantStatus, wantCrash, wantUID := propExpectedActorInfo(actor)
		ctrlWrap.onGet = func(_ context.Context, _ int, req *ateapipb.GetActorRequest) (*ateapipb.Actor, error, bool) {
			gotAtespace = req.GetActor().GetAtespace()
			gotName = req.GetActor().GetName()
			return actor, nil, true
		}
		resp, err := srv.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: id, Atespace: atespace})
		if err != nil || resp == nil {
			rt.Fatalf("non-running %v: got (%+v, %v), want response", wantStatus, resp, err)
		}
		if ctrlWrap.getCalls != 1 || guest.calls != 0 {
			rt.Fatalf("non-running %v: calls get=%d guest=%d, want 1/0", wantStatus, ctrlWrap.getCalls, guest.calls)
		}
		if gotAtespace != wantAtespace || gotName != id {
			rt.Fatalf("non-running %v: ref=(%q,%q), want (%q,%q)", wantStatus, gotAtespace, gotName, wantAtespace, id)
		}
		if resp.GetGuest() == ateenvv1alpha.GuestProbe_GUEST_PROBE_UNSPECIFIED {
			rt.Fatalf("non-running %v: returned GUEST_PROBE_UNSPECIFIED", wantStatus)
		}
		if resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_NOT_PROBED {
			rt.Fatalf("non-running %v: guest=%v, want NOT_PROBED", wantStatus, resp.GetGuest())
		}
		if resp.GetGuestBootId() != "" {
			rt.Fatalf("non-running %v: guest_boot_id=%q, want empty", wantStatus, resp.GetGuestBootId())
		}
		if resp.GetStatus() == ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_PAUSING {
			rt.Fatalf("non-running %v: returned PAUSING", wantStatus)
		}
		if resp.GetStatus() != wantStatus || resp.GetCrashReason() != wantCrash || resp.GetUid() != wantUID {
			rt.Fatalf("non-running: got (%v, %q, %q), want (%v, %q, %q)",
				resp.GetStatus(), resp.GetCrashReason(), resp.GetUid(), wantStatus, wantCrash, wantUID)
		}
		// Cross-check AE-23 parity with GetEnvironment on the same actor.
		getResp, getErr := srv.GetEnvironment(ctx, &ateenvv1alpha.GetEnvironmentRequest{Id: id, Atespace: atespace})
		if getErr != nil {
			rt.Fatalf("GetEnvironment parity check failed: %v", getErr)
		}
		if resp.GetStatus() != getResp.GetEnvironment().GetStatus() || resp.GetCrashReason() != getResp.GetEnvironment().GetCrashReason() {
			rt.Fatalf("ProbeEnvironment (%v, %q) != GetEnvironment (%v, %q)",
				resp.GetStatus(), resp.GetCrashReason(),
				getResp.GetEnvironment().GetStatus(), getResp.GetEnvironment().GetCrashReason())
		}

	case modeRouterConnErr:
		actor := drawRunningActor(rt, uid, "running")
		ctrlWrap.onGet = func(_ context.Context, _ int, req *ateapipb.GetActorRequest) (*ateapipb.Actor, error, bool) {
			gotAtespace = req.GetActor().GetAtespace()
			gotName = req.GetActor().GetName()
			return actor, nil, true
		}
		var (
			wantCode   codes.Code
			wantSubstr string
			wantExact  bool
		)
		trigger := rapid.IntRange(0, 4).Draw(rt, "router_err_trigger")
		switch trigger {
		case 0:
			poolSizes := []int{0, 1, 2, 4}
			srv.routerAddr = ""
			srv.RouterPoolSize = poolSizes[rapid.IntRange(0, len(poolSizes)-1).Draw(rt, "pool_size")]
			wantCode = codes.FailedPrecondition
			wantSubstr = "router address not configured for guest operations"
			wantExact = true
		case 1:
			poolSizes := []int{1, 2, 4}
			srv.RouterPoolSize = poolSizes[rapid.IntRange(0, len(poolSizes)-1).Draw(rt, "closed_pool")]
			srv.Close()
			wantCode = codes.Unavailable
			wantSubstr = "server is closed"
			wantExact = true
		case 2:
			srv.RouterPoolSize = 0
			srv.Close()
			wantCode = codes.Unavailable
			wantSubstr = "server is closed"
			wantExact = true
		case 3:
			// Pooled dial rejects an invalid DNS/URI target without network I/O,
			// covering both RouterPoolSize == 1 and RouterPoolSize > 1.
			srv.Close()
			srv.routerClosed = false
			srv.routerConns = nil
			poolSizes := []int{1, 2, 4}
			srv.RouterPoolSize = poolSizes[rapid.IntRange(0, len(poolSizes)-1).Draw(rt, "bad_pool")]
			srv.routerAddr = "dns://%zz/bad"
			wantCode = codes.Internal
			wantSubstr = "dialing pooled guest router dns://%zz/bad:"
		default:
			srv.Close()
			srv.routerClosed = false
			srv.routerConns = nil
			srv.RouterPoolSize = 0
			srv.routerAddr = "dns://%zz/bad"
			wantCode = codes.Internal
			wantSubstr = "dialing guest router for " + wantAtespace + "/" + id + ":"
		}
		resp, err := srv.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: id, Atespace: atespace})
		if ctrlWrap.getCalls != 1 || guest.calls != 0 {
			rt.Fatalf("routerConn err %d: calls get=%d guest=%d, want 1/0", trigger, ctrlWrap.getCalls, guest.calls)
		}
		if gotAtespace != wantAtespace || gotName != id {
			rt.Fatalf("routerConn err %d: ref=(%q,%q), want (%q,%q)", trigger, gotAtespace, gotName, wantAtespace, id)
		}
		if resp != nil {
			rt.Fatalf("routerConn err %d: got resp %+v, want nil", trigger, resp)
		}
		gotMsg := status.Convert(err).Message()
		if status.Code(err) != wantCode {
			rt.Fatalf("routerConn err %d: got code %v (%q), want %v", trigger, status.Code(err), gotMsg, wantCode)
		}
		if wantExact && gotMsg != wantSubstr {
			rt.Fatalf("routerConn err %d: message=%q, want exact %q", trigger, gotMsg, wantSubstr)
		}
		if !wantExact && !strings.Contains(gotMsg, wantSubstr) {
			rt.Fatalf("routerConn err %d: message=%q, want substring %q", trigger, gotMsg, wantSubstr)
		}
	}
}

// TestPropProbeBootIDTrailers verifies AE-25 single-try guest replies and
// x-ate-env-guest-boot-id trailer validation under synctest's fake clock: OK
// and all non-OK reachable gRPC codes, exact ASCII hex boundaries ('/', ':',
// '@', 'G', '`', 'g'), multi-byte and invalid UTF-8, empty slice and reversed
// multi-value trailers, TLS rejection advice and RouterIdentity, and live
// Canceled/Deadline.
func TestPropProbeBootIDTrailers(t *testing.T) {
	setDefaultRapidChecks(t, propProbeDefaultChecks)
	synctestrapid.Check(t, checkProbeBootIDTrailers)
}

func checkProbeBootIDTrailers(bt *testing.T, rt *rapid.T) {
	atespace, wantAtespace, id := drawAtespaceAndID(rt)
	uids := []string{"", "uid-1", "uid-2"}
	uid := uids[rapid.IntRange(0, len(uids)-1).Draw(rt, "uid")]
	actor := drawRunningActor(rt, uid, "running")
	_, _, wantUID := propExpectedActorInfo(actor)

	md, rawVals := drawBootIDTrailer(rt, "trailer", true)

	const (
		replyReachable = iota
		replyTLSReject
		replyCanceled
		replyDeadline
	)
	var (
		replyKind int
		guestCode codes.Code
		guestErr  error
	)
	// Keep codes.OK in the middle so rapid's bias toward 0 exercises all 13
	// non-OK reachable codes, and attach propProbeRejectedCertText to
	// non-Unavailable errors so routertls.RejectedCertificate cannot fire on
	// non-Unavailable replies.
	p := rapid.IntRange(0, 99).Draw(rt, "reply_p")
	switch {
	case p < 28:
		replyKind = replyReachable
		guestCode = probeNonOKReachableCodes[rapid.IntRange(0, len(probeNonOKReachableCodes)-1).Draw(rt, "rcode")]
		msg := "guest reply " + guestCode.String()
		if rapid.IntRange(0, 3).Draw(rt, "spoof_tls_msg") == 1 {
			msg = propProbeRejectedCertText
		}
		guestErr = status.Error(guestCode, msg)
	case p < 68:
		replyKind = replyReachable
		guestCode = codes.OK
	case p < 80:
		replyKind = replyTLSReject
		guestCode = codes.Unavailable
		guestErr = status.Error(codes.Unavailable, propProbeRejectedCertText)
	case p < 90:
		replyKind = replyCanceled
		guestCode = codes.Canceled
		msg := "upstream canceled"
		if rapid.IntRange(0, 2).Draw(rt, "spoof_tls_cancel") == 1 {
			msg = propProbeRejectedCertText
		}
		guestErr = status.Error(codes.Canceled, msg)
	default:
		replyKind = replyDeadline
		guestCode = codes.DeadlineExceeded
		msg := "upstream deadline"
		if rapid.IntRange(0, 2).Draw(rt, "spoof_tls_deadline") == 1 {
			msg = propProbeRejectedCertText
		}
		guestErr = status.Error(codes.DeadlineExceeded, msg)
	}

	var (
		gotAtespace  string
		gotName      string
		gotProcessID string
		gotTarget    any
	)
	ctrlWrap := &probeControlWrapper{
		onGet: func(_ context.Context, call int, req *ateapipb.GetActorRequest) (*ateapipb.Actor, error, bool) {
			if call > 1 {
				return nil, status.Error(codes.Internal, "unexpected retry reread in single-try trailer test"), true
			}
			gotAtespace = req.GetActor().GetAtespace()
			gotName = req.GetActor().GetName()
			return actor, nil, true
		},
	}
	guest := &probeGuestInterceptor{
		fn: func(gctx context.Context, _ int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
			gotProcessID = req.GetProcessId()
			gotTarget = gctx.Value(targetActorCtxKey{})
			return md, guestErr
		},
	}

	srv, _, err := newProbeTestServer(guest, ctrlWrap)
	if err != nil {
		rt.Fatalf("newProbeTestServer: %v", err)
	}
	bt.Cleanup(srv.Close)
	srv.ProbeRunningBudget = time.Hour
	routerIDs := []string{"", "spiffe://cluster.local/ns/ate-env/sa/ate-env-api"}
	srv.RouterIdentity = routerIDs[rapid.IntRange(0, len(routerIDs)-1).Draw(rt, "router_id")]

	resp, err := srv.ProbeEnvironment(context.Background(), &ateenvv1alpha.ProbeEnvironmentRequest{Id: id, Atespace: atespace})
	if gotAtespace != wantAtespace || gotName != id {
		rt.Fatalf("ref=(%q,%q), want (%q,%q)", gotAtespace, gotName, wantAtespace, id)
	}
	if gotProcessID != propProbeProcessID {
		rt.Fatalf("process_id=%q, want %q", gotProcessID, propProbeProcessID)
	}
	if gotTarget != wantAtespace+"/"+id {
		rt.Fatalf("targetActor=%v, want %q", gotTarget, wantAtespace+"/"+id)
	}
	if ctrlWrap.getCalls != 1 || guest.calls != 1 {
		rt.Fatalf("calls get=%d guest=%d, want 1/1", ctrlWrap.getCalls, guest.calls)
	}

	switch replyKind {
	case replyTLSReject:
		if resp != nil || status.Code(err) != codes.FailedPrecondition {
			rt.Fatalf("tls reject: got (%+v, %v), want FailedPrecondition", resp, err)
		}
		msg := status.Convert(err).Message()
		if !strings.Contains(msg, propProbeRejectedCertText) {
			rt.Fatalf("tls reject: message %q missing underlying TLS error %q", msg, propProbeRejectedCertText)
		}
		if !strings.Contains(msg, "ATE_INGRESS_ALLOWED_SPIFFE_IDS") {
			rt.Fatalf("tls reject: message %q missing allow-list advice", msg)
		}
		if srv.RouterIdentity != "" {
			if !strings.Contains(msg, srv.RouterIdentity) {
				rt.Fatalf("tls reject: message %q missing RouterIdentity %q", msg, srv.RouterIdentity)
			}
		} else if strings.Contains(msg, "spiffe://") || strings.Contains(msg, "client certificate (") {
			rt.Fatalf("tls reject: message %q included identity note with empty RouterIdentity", msg)
		}
	case replyCanceled, replyDeadline:
		if resp != nil || status.Code(err) != guestCode {
			rt.Fatalf("live %v: got (%+v, %v), want code %v", guestCode, resp, err, guestCode)
		}
		if status.Convert(err).Message() != status.Convert(guestErr).Message() {
			rt.Fatalf("live %v: message=%q, want %q", guestCode, status.Convert(err).Message(), status.Convert(guestErr).Message())
		}
	default:
		if err != nil || resp == nil {
			rt.Fatalf("reachable %v: got (%+v, %v), want REACHABLE", guestCode, resp, err)
		}
		wantBoot := propExpectedBootID(rawVals)
		if resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE ||
			resp.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING ||
			resp.GetCrashReason() != "" ||
			resp.GetUid() != wantUID ||
			resp.GetGuestBootId() != wantBoot {
			rt.Fatalf("reachable %v: got %+v, want RUNNING/REACHABLE uid=%q boot=%q raw=%q",
				guestCode, resp, wantUID, wantBoot, rawVals)
		}
	}
}

type probeCutErrKind int

const (
	cutErrFromCtx probeCutErrKind = iota
	cutErrCanceled
	cutErrDeadline
	cutErrWrappedCtxCanceled
	cutErrWrappedCtxDeadline
)

type probeRereadKind int

const (
	rereadRunningSameUID probeRereadKind = iota
	rereadRunningNewUID
	rereadRunningClearUID
	rereadNonRunning
	rereadTransientErr
	rereadNonTransientErr
)

type probeRereadSpec struct {
	hang    bool
	latency time.Duration
	cutErr  probeCutErrKind
	kind    probeRereadKind
	actor   *ateapipb.Actor
	errSpec probeReadErrSpec
}

type probeTryKind int

const (
	tryUnavailable probeTryKind = iota
	tryTLSRejected
	tryReachable
	tryLiveCanceled
	tryLiveDeadline
)

type probeTrySpec struct {
	hang          bool
	latency       time.Duration
	cutErr        probeCutErrKind
	cutUnavail    bool
	kind          probeTryKind
	reachableCode codes.Code
	spoofTLSMsg   bool
	unavailMsg    string
	trailerMD     metadata.MD
	trailerRaw    []string
}

type probeLoopStep struct {
	reread probeRereadSpec
	try    probeTrySpec
}

type recordedRead struct {
	start       time.Time
	end         time.Time
	hasDeadline bool
	deadline    time.Time
	atespace    string
	name        string
	actor       *ateapipb.Actor
	err         error
	isCtxLike   bool
	wantErrCode codes.Code
	transient   bool
}

type recordedTry struct {
	start       time.Time
	end         time.Time
	hasDeadline bool
	deadline    time.Time
	processID   string
	targetActor any
	err         error
	tlsRejected bool
	trailerRaw  []string
}

func makeCutErr(ctx context.Context, kind probeCutErrKind, allowWrapped bool) (error, codes.Code, bool) {
	switch kind {
	case cutErrCanceled:
		return status.Error(codes.Canceled, "cut canceled"), codes.Canceled, true
	case cutErrDeadline:
		return status.Error(codes.DeadlineExceeded, "cut deadline"), codes.DeadlineExceeded, true
	case cutErrWrappedCtxCanceled:
		if allowWrapped {
			return fmt.Errorf("cut wrapped: %w", context.Canceled), codes.Internal, true
		}
		return status.Error(codes.Canceled, "cut canceled"), codes.Canceled, true
	case cutErrWrappedCtxDeadline:
		if allowWrapped {
			return fmt.Errorf("cut wrapped: %w", context.DeadlineExceeded), codes.Internal, true
		}
		return status.Error(codes.DeadlineExceeded, "cut deadline"), codes.DeadlineExceeded, true
	default:
		if ctx.Err() == nil && ctx.Value(unfiredDeadlineKey{}) != nil {
			return status.Error(codes.DeadlineExceeded, "unfired deadline expired"), codes.DeadlineExceeded, true
		}
		se := status.FromContextError(ctx.Err())
		return se.Err(), se.Code(), true
	}
}

func ctxCutStatus(ctx context.Context) *status.Status {
	if ctx.Err() == nil && ctx.Value(unfiredDeadlineKey{}) != nil {
		return status.New(codes.DeadlineExceeded, "unfired deadline expired")
	}
	return status.FromContextError(ctx.Err())
}

func drawCloneWithUID(src *ateapipb.Actor, uid string) *ateapipb.Actor {
	if src == nil {
		return nil
	}
	var meta *ateapipb.ResourceMetadata
	if uid != "" || src.Metadata != nil {
		meta = &ateapipb.ResourceMetadata{Uid: uid}
	}
	return &ateapipb.Actor{
		Metadata: meta,
		Status:   src.GetStatus(),
	}
}

func drawCompactTrailer(rt *rapid.T, label string) (metadata.MD, []string) {
	switch rapid.IntRange(0, 4).Draw(rt, label+"_t") {
	case 0:
		return nil, nil
	case 1:
		return metadata.MD{}, nil
	case 2:
		v := drawHex32(rt, 0, label+"_v")
		return metadata.Pairs(propProbeBootIDHeader, v), []string{v}
	case 3:
		v := drawHex32(rt, 2, label+"_m")
		return metadata.Pairs(propProbeBootIDHeader, v), []string{v}
	default:
		return metadata.Pairs(propProbeBootIDHeader, "not-valid-boot-id"), []string{"not-valid-boot-id"}
	}
}

func drawLoopSteps(rt *rapid.T, minSteps, maxSteps int) []probeLoopStep {
	n := rapid.IntRange(minSteps, maxSteps).Draw(rt, "n_steps")
	steps := make([]probeLoopStep, n)
	for i := range n {
		var rr probeRereadSpec
		if i > 0 {
			rr.hang = rapid.IntRange(0, 7).Draw(rt, "rr_hang") == 0
			if rr.hang {
				rr.cutErr = probeCutErrKind(rapid.IntRange(0, 4).Draw(rt, "rr_cut"))
			} else {
				if rapid.IntRange(0, 2).Draw(rt, "rr_slow") == 0 {
					rr.latency = time.Duration(rapid.Int64Range(1, 350).Draw(rt, "rr_lat")) * time.Millisecond
					rr.cutErr = probeCutErrKind(rapid.IntRange(0, 4).Draw(rt, "rr_cut"))
				}
				rrPick := rapid.IntRange(0, 99).Draw(rt, "rr_pick")
				switch {
				case rrPick < 24:
					rr.kind = rereadRunningSameUID
					rr.actor = drawRunningActor(rt, "", "rr_rs")
				case rrPick < 42:
					rr.kind = rereadRunningNewUID
					rr.actor = drawRunningActor(rt, fmt.Sprintf("uid-gen-%d", i+1), "rr_rn")
				case rrPick < 52:
					// RUNNING re-read clearing UID (empty string or nil metadata).
					rr.kind = rereadRunningClearUID
					rr.actor = drawRunningActor(rt, "", "rr_rclear")
				case rrPick < 68:
					rr.kind = rereadNonRunning
					uid := ""
					if rapid.Bool().Draw(rt, "rr_nr_uid") {
						uid = fmt.Sprintf("uid-nr-%d", i+1)
					}
					rr.actor = drawNonRunningActor(rt, uid, "rr_nr")
				case rrPick < 82:
					rr.kind = rereadTransientErr
					rr.errSpec = probeTransientReadErrs[rapid.IntRange(0, len(probeTransientReadErrs)-1).Draw(rt, "rr_te")]
				default:
					rr.kind = rereadNonTransientErr
					rr.errSpec = probeNonTransientReadErrs[rapid.IntRange(0, len(probeNonTransientReadErrs)-1).Draw(rt, "rr_nte")]
				}
			}
		}

		var tr probeTrySpec
		tr.hang = rapid.IntRange(0, 7).Draw(rt, "tr_hang") == 1
		if tr.hang {
			tr.cutErr = probeCutErrKind(rapid.IntRange(0, 2).Draw(rt, "tr_cut"))
			tr.cutUnavail = rapid.IntRange(0, 3).Draw(rt, "tr_cu") == 1
		} else {
			if rapid.IntRange(0, 2).Draw(rt, "tr_slow") == 1 {
				tr.latency = time.Duration(rapid.Int64Range(1, 300).Draw(rt, "tr_lat")) * time.Millisecond
				tr.cutErr = probeCutErrKind(rapid.IntRange(0, 2).Draw(rt, "tr_cut"))
				tr.cutUnavail = rapid.IntRange(0, 3).Draw(rt, "tr_cu") == 1
			}
			trPick := rapid.IntRange(0, 99).Draw(rt, "tr_pick")
			unavailCutoff := 52
			tlsCutoff := 58
			reachCutoff := 84
			if i == 0 {
				unavailCutoff = 68
				tlsCutoff = 73
				reachCutoff = 88
			}
			switch {
			case trPick < unavailCutoff:
				tr.kind = tryUnavailable
				tr.unavailMsg = probeUnavailableMsgs[rapid.IntRange(0, len(probeUnavailableMsgs)-1).Draw(rt, "tr_umsg")]
			case trPick < tlsCutoff:
				tr.kind = tryTLSRejected
			case trPick < reachCutoff:
				tr.kind = tryReachable
				tr.reachableCode = probeReachableCodes[rapid.IntRange(0, len(probeReachableCodes)-1).Draw(rt, "tr_rc")]
				if tr.reachableCode != codes.OK {
					tr.spoofTLSMsg = rapid.IntRange(0, 3).Draw(rt, "tr_spoof") == 1
				}
			case trPick < 94:
				tr.kind = tryLiveCanceled
				tr.spoofTLSMsg = rapid.IntRange(0, 3).Draw(rt, "tr_spoof_c") == 1
			default:
				tr.kind = tryLiveDeadline
				tr.spoofTLSMsg = rapid.IntRange(0, 3).Draw(rt, "tr_spoof_d") == 1
			}
		}
		tr.trailerMD, tr.trailerRaw = drawCompactTrailer(rt, "tr_md")
		steps[i] = probeLoopStep{reread: rr, try: tr}
	}
	return steps
}

type probeTraceExpect struct {
	wantAtespace      string
	wantID            string
	effectiveBudget   time.Duration
	routerIdentity    string
	hasCallerDeadline bool
	callerDeadline    time.Time
	cancelSet         bool
	cancelAt          time.Time
}

func verifyProbeTrace(
	rt *rapid.T,
	exp probeTraceExpect,
	reads []recordedRead,
	tries []recordedTry,
	resp *ateenvv1alpha.ProbeEnvironmentResponse,
	callErr error,
	retTime time.Time,
) {
	if (resp == nil) == (callErr == nil) {
		rt.Fatalf("resp/err mismatch: resp=%+v err=%v", resp, callErr)
	}
	if resp != nil {
		if resp.GetGuest() == ateenvv1alpha.GuestProbe_GUEST_PROBE_UNSPECIFIED {
			rt.Fatalf("returned GUEST_PROBE_UNSPECIFIED")
		}
		if resp.GetStatus() == ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_PAUSING {
			rt.Fatalf("returned PAUSING")
		}
		if resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE && resp.GetGuestBootId() != "" {
			rt.Fatalf("guest_boot_id leaked on %v: %q", resp.GetGuest(), resp.GetGuestBootId())
		}
		if resp.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_CRASHED && resp.GetCrashReason() != "" {
			rt.Fatalf("crash_reason leaked on %v: %q", resp.GetStatus(), resp.GetCrashReason())
		}
	}
	if len(reads) == 0 {
		rt.Fatalf("expected at least 1 GetActor call")
	}
	for i, r := range reads {
		if r.atespace != exp.wantAtespace || r.name != exp.wantID {
			rt.Fatalf("read %d ref=(%q,%q), want (%q,%q)", i+1, r.atespace, r.name, exp.wantAtespace, exp.wantID)
		}
	}
	wantTarget := exp.wantAtespace + "/" + exp.wantID
	for i, tr := range tries {
		if tr.processID != propProbeProcessID {
			rt.Fatalf("try %d process_id=%q, want %q", i+1, tr.processID, propProbeProcessID)
		}
		if tr.targetActor != wantTarget {
			rt.Fatalf("try %d targetActor=%v, want %q", i+1, tr.targetActor, wantTarget)
		}
	}

	initRead := reads[0]
	if initRead.hasDeadline != exp.hasCallerDeadline || (exp.hasCallerDeadline && !initRead.deadline.Equal(exp.callerDeadline)) {
		rt.Fatalf("init read deadline=(%v,%v), want (%v,%v)", initRead.hasDeadline, initRead.deadline, exp.hasCallerDeadline, exp.callerDeadline)
	}

	callerErrAt := func(at time.Time) codes.Code {
		if exp.cancelSet && !at.Before(exp.cancelAt) {
			return codes.Canceled
		}
		if exp.hasCallerDeadline && !at.Before(exp.callerDeadline) {
			return codes.DeadlineExceeded
		}
		return codes.OK
	}

	if initRead.err != nil {
		if len(reads) != 1 || len(tries) != 0 {
			rt.Fatalf("failed init read had reads=%d tries=%d, want 1/0", len(reads), len(tries))
		}
		if callErr == nil || status.Code(callErr) != initRead.wantErrCode {
			rt.Fatalf("failed init read: got (%+v, %v), want code %v", resp, callErr, initRead.wantErrCode)
		}
		if !retTime.Equal(initRead.end) {
			rt.Fatalf("failed init read returned at %v, want %v", retTime, initRead.end)
		}
		return
	}

	lastStatus, lastCrash, lastUID := propExpectedActorInfo(initRead.actor)
	if lastStatus != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING {
		// AE-32 (probe.go:103-111): non-RUNNING initial read returns
		// NOT_PROBED without calling callerContextErr.
		if len(reads) != 1 || len(tries) != 0 {
			rt.Fatalf("non-running init read had reads=%d tries=%d, want 1/0", len(reads), len(tries))
		}
		if callErr != nil || resp == nil {
			rt.Fatalf("non-running init read: got err %v, want NOT_PROBED", callErr)
		}
		if resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_NOT_PROBED ||
			resp.GetStatus() != lastStatus ||
			resp.GetCrashReason() != lastCrash ||
			resp.GetUid() != lastUID ||
			resp.GetGuestBootId() != "" {
			rt.Fatalf("non-running init read: got %+v, want (%v, %q, %q, NOT_PROBED)", resp, lastStatus, lastCrash, lastUID)
		}
		if !retTime.Equal(initRead.end) {
			rt.Fatalf("non-running init read returned at %v, want %v", retTime, initRead.end)
		}
		return
	}

	if len(tries) == 0 {
		rt.Fatalf("running init read produced 0 GetProcess calls")
	}
	attempt1Start := tries[0].start
	if !attempt1Start.Equal(initRead.end) {
		rt.Fatalf("attempt 1 started at %v, init read ended at %v", attempt1Start, initRead.end)
	}
	budgetDeadline := attempt1Start.Add(exp.effectiveBudget)
	wantDeadline := budgetDeadline
	if exp.hasCallerDeadline && exp.callerDeadline.Before(wantDeadline) {
		wantDeadline = exp.callerDeadline
	}

	for i, tr := range tries {
		if !tr.hasDeadline || !tr.deadline.Equal(wantDeadline) {
			rt.Fatalf("try %d deadline=(%v,%v), want (true,%v) [budget=%s]", i+1, tr.hasDeadline, tr.deadline, wantDeadline, exp.effectiveBudget)
		}
	}
	for i, rr := range reads[1:] {
		if !rr.hasDeadline || !rr.deadline.Equal(wantDeadline) {
			rt.Fatalf("reread %d deadline=(%v,%v), want (true,%v)", i+1, rr.hasDeadline, rr.deadline, wantDeadline)
		}
	}

	backoff := propProbeInitialBackoff
	rereads := reads[1:]

	assertUnreachable := func(wantAt time.Time, why string) {
		if callErr != nil || resp == nil {
			rt.Fatalf("%s: got err %v, want UNREACHABLE", why, callErr)
		}
		if !wantAt.Equal(budgetDeadline) || !retTime.Equal(budgetDeadline) {
			rt.Fatalf("%s: UNREACHABLE at %v (wantAt=%v), budgetDeadline=%v", why, retTime, wantAt, budgetDeadline)
		}
		if resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_UNREACHABLE ||
			resp.GetStatus() != lastStatus ||
			resp.GetCrashReason() != lastCrash ||
			resp.GetUid() != lastUID ||
			resp.GetGuestBootId() != "" {
			rt.Fatalf("%s: got %+v, want (%v, %q, %q, UNREACHABLE, empty)", why, resp, lastStatus, lastCrash, lastUID)
		}
	}
	assertErr := func(wantCode codes.Code, wantAt time.Time, why string) {
		if resp != nil || status.Code(callErr) != wantCode {
			rt.Fatalf("%s: got (%+v, %v), want code %v", why, resp, callErr, wantCode)
		}
		if !retTime.Equal(wantAt) {
			rt.Fatalf("%s: returned at %v, want %v", why, retTime, wantAt)
		}
	}
	assertNoMoreCalls := func(usedRereads, usedTries int, why string) {
		if len(rereads) != usedRereads || len(tries) != usedTries {
			rt.Fatalf("%s: extra calls rereads=%d/%d tries=%d/%d", why, len(rereads), usedRereads, len(tries), usedTries)
		}
	}

	for attempt := 1; ; attempt++ {
		if attempt > 1 {
			rrIdx := attempt - 2
			prevEnd := tries[attempt-2].end
			wantWake := prevEnd.Add(min(backoff, budgetDeadline.Sub(prevEnd)))
			backoff = min(backoff*2, propProbeMaxBackoff)

			if c := callerErrAt(wantWake); c != codes.OK {
				assertNoMoreCalls(rrIdx, attempt-1, "caller ended during backoff")
				wantAt := wantWake
				if exp.cancelSet && exp.cancelAt.Before(wantAt) {
					wantAt = exp.cancelAt
				}
				if exp.hasCallerDeadline && exp.callerDeadline.Before(wantAt) {
					wantAt = exp.callerDeadline
				}
				assertErr(c, wantAt, "caller ended during backoff")
				return
			}
			if !wantWake.Before(budgetDeadline) {
				assertNoMoreCalls(rrIdx, attempt-1, "budget expired after backoff")
				assertUnreachable(wantWake, "budget expired after backoff")
				return
			}
			if rrIdx >= len(rereads) {
				rt.Fatalf("attempt %d: missing expected reread at %v", attempt, wantWake)
			}
			rr := rereads[rrIdx]
			if !rr.start.Equal(wantWake) {
				rt.Fatalf("reread %d started at %v, want %v (backoff mismatch)", rrIdx+1, rr.start, wantWake)
			}
			if rr.err != nil {
				if c := callerErrAt(rr.end); c != codes.OK {
					assertNoMoreCalls(rrIdx+1, attempt-1, "caller ended during failed reread")
					assertErr(c, rr.end, "caller ended during failed reread")
					return
				}
				// AE-31: a re-read ended by the budget (including Canceled or wrapped
				// context errors once the budget expires) keeps prior state.
				readTimedOut := !rr.end.Before(budgetDeadline) && rr.isCtxLike
				if !readTimedOut && !rr.transient {
					assertNoMoreCalls(rrIdx+1, attempt-1, "non-transient reread error")
					assertErr(rr.wantErrCode, rr.end, "non-transient reread error")
					return
				}
			} else {
				lastStatus, lastCrash, lastUID = propExpectedActorInfo(rr.actor)
				if lastStatus != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING {
					// AE-32 (probe.go:160-167): non-RUNNING re-read returns
					// NOT_PROBED without calling callerContextErr.
					assertNoMoreCalls(rrIdx+1, attempt-1, "reread left RUNNING")
					if callErr != nil || resp == nil {
						rt.Fatalf("reread left RUNNING: got err %v, want NOT_PROBED", callErr)
					}
					if resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_NOT_PROBED ||
						resp.GetStatus() != lastStatus ||
						resp.GetCrashReason() != lastCrash ||
						resp.GetUid() != lastUID ||
						resp.GetGuestBootId() != "" {
						rt.Fatalf("reread left RUNNING: got %+v, want (%v, %q, %q, NOT_PROBED)", resp, lastStatus, lastCrash, lastUID)
					}
					if !retTime.Equal(rr.end) {
						rt.Fatalf("reread left RUNNING returned at %v, want %v", retTime, rr.end)
					}
					return
				}
			}
			if c := callerErrAt(rr.end); c != codes.OK {
				assertNoMoreCalls(rrIdx+1, attempt-1, "caller ended after reread")
				assertErr(c, rr.end, "caller ended after reread")
				return
			}
			if !rr.end.Before(budgetDeadline) {
				assertNoMoreCalls(rrIdx+1, attempt-1, "budget expired after reread")
				assertUnreachable(rr.end, "budget expired after reread")
				return
			}
		}

		trIdx := attempt - 1
		if trIdx >= len(tries) {
			rt.Fatalf("attempt %d: missing expected GetProcess call", attempt)
		}
		tr := tries[trIdx]
		if trIdx > 0 && !tr.start.Equal(rereads[trIdx-1].end) {
			rt.Fatalf("try %d started at %v, reread %d ended at %v", attempt, tr.start, trIdx, rereads[trIdx-1].end)
		}
		code := status.Code(tr.err)
		switch code {
		case codes.Unavailable:
			if tr.tlsRejected {
				// AE-32 (probe.go:190-193): TLS cert rejection returns
				// FailedPrecondition without calling callerContextErr.
				assertNoMoreCalls(trIdx, attempt, "tls cert rejected")
				assertErr(codes.FailedPrecondition, tr.end, "tls cert rejected")
				msg := status.Convert(callErr).Message()
				if !strings.Contains(msg, propProbeRejectedCertText) {
					rt.Fatalf("tls cert rejected: message %q missing underlying TLS error %q", msg, propProbeRejectedCertText)
				}
				if !strings.Contains(msg, "ATE_INGRESS_ALLOWED_SPIFFE_IDS") {
					rt.Fatalf("tls cert rejected: message %q missing allow-list advice", msg)
				}
				if exp.routerIdentity != "" {
					if !strings.Contains(msg, exp.routerIdentity) {
						rt.Fatalf("tls cert rejected: message %q missing RouterIdentity %q", msg, exp.routerIdentity)
					}
				} else if strings.Contains(msg, "spiffe://") || strings.Contains(msg, "client certificate (") {
					rt.Fatalf("tls cert rejected: message %q included identity note with empty RouterIdentity", msg)
				}
				return
			}
		case codes.Canceled, codes.DeadlineExceeded:
			assertNoMoreCalls(trIdx, attempt, "try canceled/deadline")
			if c := callerErrAt(tr.end); c != codes.OK {
				assertErr(c, tr.end, "caller ended on try")
				return
			}
			if !tr.end.Before(budgetDeadline) {
				assertUnreachable(tr.end, "budget ended try")
				return
			}
			assertErr(code, tr.end, "live try canceled/deadline")
			if status.Convert(callErr).Message() != status.Convert(tr.err).Message() {
				rt.Fatalf("live try %v: message=%q, want %q", code, status.Convert(callErr).Message(), status.Convert(tr.err).Message())
			}
			return
		default:
			// AE-32 (probe.go:208-220): reachable guest replies return
			// REACHABLE without calling callerContextErr.
			assertNoMoreCalls(trIdx, attempt, "try reachable")
			if callErr != nil || resp == nil {
				rt.Fatalf("try reachable (%v): got err %v", code, callErr)
			}
			wantBoot := propExpectedBootID(tr.trailerRaw)
			if resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE ||
				resp.GetStatus() != lastStatus ||
				resp.GetCrashReason() != lastCrash ||
				resp.GetUid() != lastUID ||
				resp.GetGuestBootId() != wantBoot {
				rt.Fatalf("try reachable (%v): got %+v, want (%v, %q, %q, REACHABLE, %q)",
					code, resp, lastStatus, lastCrash, lastUID, wantBoot)
			}
			if !retTime.Equal(tr.end) {
				rt.Fatalf("try reachable (%v) returned at %v, want %v", code, retTime, tr.end)
			}
			return
		}

		if c := callerErrAt(tr.end); c != codes.OK {
			assertNoMoreCalls(trIdx, attempt, "caller ended after unavailable try")
			assertErr(c, tr.end, "caller ended after unavailable try")
			return
		}
		if !tr.end.Before(budgetDeadline) {
			assertNoMoreCalls(trIdx, attempt, "budget expired after unavailable try")
			assertUnreachable(tr.end, "budget expired after unavailable try")
			return
		}
	}
}

func waitOrCutCtx(ctx context.Context, hasDeadline bool, deadline time.Time, lat time.Duration, hang bool) bool {
	if ctx.Err() != nil {
		return true
	}
	if hang {
		<-ctx.Done()
		return true
	}
	if hasDeadline {
		rem := time.Until(deadline)
		if rem <= 0 || lat >= rem {
			if ctx.Value(unfiredDeadlineKey{}) != nil {
				if rem > 0 {
					time.Sleep(rem)
				}
				return true
			}
			<-ctx.Done()
			return true
		}
	}
	if lat == 0 {
		return false
	}
	timer := time.NewTimer(lat)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return true
	case <-timer.C:
		return false
	}
}

// TestPropProbeRetryLoop verifies AE-26, AE-31, and live AE-32 retry behavior
// without caller cancellation noise: budget defaults and anchoring after slow
// initial reads, exact ctx.Deadline() on every read and try, clamped backoff
// (200 ms, 400 ms, 500 ms), atespace/id/targetActor propagation, state and
// crash_reason transitions, UID replacement, all transient vs non-transient
// re-read errors, per-attempt trailer isolation (no leak from earlier
// Unavailable tries into later REACHABLE tries with nil metadata), TLS reject,
// and live Canceled/DeadlineExceeded.
func TestPropProbeRetryLoop(t *testing.T) {
	setDefaultRapidChecks(t, propProbeDefaultChecks)
	synctestrapid.Check(t, checkProbeRetryLoop)
}

func checkProbeRetryLoop(bt *testing.T, rt *rapid.T) {
	atespace, wantAtespace, id := drawAtespaceAndID(rt)

	// Place budget <= 0 in the middle so rapid's edge bias does not starve
	// explicit positive budgets.
	var rawBudget time.Duration
	bp := rapid.IntRange(0, 99).Draw(rt, "budget_p")
	switch {
	case bp < 30:
		rawBudget = time.Duration(rapid.Int64Range(151, 1800).Draw(rt, "budget_med")) * time.Millisecond
	case bp < 55:
		rawBudget = time.Duration(rapid.Int64Range(1801, 4500).Draw(rt, "budget_large")) * time.Millisecond
	case bp < 70:
		rawBudget = time.Duration(rapid.Int64Range(-1000, 0).Draw(rt, "budget_nonpos")) * time.Millisecond
	case bp < 85:
		rawBudget = time.Duration(rapid.Int64Range(1, 150).Draw(rt, "budget_tiny")) * time.Millisecond
	default:
		rawBudget = time.Duration(rapid.Int64Range(1801, 4500).Draw(rt, "budget_large2")) * time.Millisecond
	}
	effectiveBudget := rawBudget
	if effectiveBudget <= 0 {
		effectiveBudget = propProbeDefaultBudget
	}

	var initLatency time.Duration
	if rapid.IntRange(0, 3).Draw(rt, "init_slow") != 2 {
		initLatency = time.Duration(rapid.Int64Range(1, 1200).Draw(rt, "init_lat")) * time.Millisecond
	}
	initUID := ""
	if rapid.Bool().Draw(rt, "has_init_uid") {
		initUID = "uid-init"
	}
	initActor := drawRunningActor(rt, initUID, "init_actor")

	const (
		scenGeneral = iota
		scenNonTransientReread
		scenNonRunningTransition
		scenDeepBackoff
		scenTrailerIsolation
	)
	// Keep scenGeneral's cutoff compact at 0 to account for rapid's small-int
	// bias while giving targeted sweeps generous reach at 1,000 checks.
	var scen int
	sp := rapid.IntRange(0, 99).Draw(rt, "scen_p")
	switch {
	case sp < 22:
		scen = scenGeneral
	case sp < 46:
		scen = scenNonTransientReread
	case sp < 68:
		scen = scenNonRunningTransition
	case sp < 84:
		scen = scenDeepBackoff
	default:
		scen = scenTrailerIsolation
	}

	var steps []probeLoopStep
	switch scen {
	case scenGeneral:
		steps = drawLoopSteps(rt, 1, propProbeMaxLoopSteps)

	case scenDeepBackoff:
		// Guarantee >= 4 attempts to exercise full 200ms -> 400ms -> 500ms -> 500ms backoff.
		if effectiveBudget < 1600*time.Millisecond {
			rawBudget = time.Duration(rapid.Int64Range(1600, 3200).Draw(rt, "deep_budget")) * time.Millisecond
			effectiveBudget = rawBudget
		}
		target := rapid.IntRange(4, 6).Draw(rt, "deep_n")
		steps = make([]probeLoopStep, target)
		for i := range target {
			validBoot := drawHex32(rt, i%3, "deep_boot")
			steps[i].try = probeTrySpec{
				kind:       tryUnavailable,
				latency:    time.Duration(rapid.Int64Range(0, 20).Draw(rt, "deep_tlat")) * time.Millisecond,
				unavailMsg: probeUnavailableMsgs[rapid.IntRange(0, len(probeUnavailableMsgs)-1).Draw(rt, "deep_umsg")],
				trailerMD:  metadata.Pairs(propProbeBootIDHeader, validBoot),
				trailerRaw: []string{validBoot},
			}
			if i > 0 {
				switch rapid.IntRange(0, 3).Draw(rt, "deep_rr") {
				case 0:
					steps[i].reread = probeRereadSpec{
						kind:  rereadRunningSameUID,
						actor: drawRunningActor(rt, "", "deep_rs"),
					}
				case 1:
					steps[i].reread = probeRereadSpec{
						kind:  rereadRunningNewUID,
						actor: drawRunningActor(rt, fmt.Sprintf("uid-deep-%d", i+1), "deep_rn"),
					}
				case 2:
					steps[i].reread = probeRereadSpec{
						kind:  rereadRunningClearUID,
						actor: drawRunningActor(rt, "", "deep_rclear"),
					}
				default:
					steps[i].reread = probeRereadSpec{
						kind:    rereadTransientErr,
						errSpec: probeTransientReadErrs[rapid.IntRange(0, len(probeTransientReadErrs)-1).Draw(rt, "deep_te")],
					}
				}
			}
		}
		// Optional terminal event on the final step (otherwise runs to UNREACHABLE).
		switch rapid.IntRange(0, 3).Draw(rt, "deep_end") {
		case 0:
			// Keep Unavailable through budget expiry -> UNREACHABLE with no boot_id leak.
		case 1:
			steps[target-1].try.kind = tryReachable
			steps[target-1].try.reachableCode = probeReachableCodes[rapid.IntRange(0, len(probeReachableCodes)-1).Draw(rt, "deep_rc")]
			steps[target-1].try.trailerMD = nil
			steps[target-1].try.trailerRaw = nil
		case 2:
			steps[target-1].try.kind = tryTLSRejected
		default:
			steps[target-1].reread.kind = rereadNonRunning
			steps[target-1].reread.actor = &ateapipb.Actor{
				Metadata: &ateapipb.ResourceMetadata{Uid: "uid-deep-crash"},
				Status: &ateapipb.ActorStatus{
					State: ateapipb.ActorState_ACTOR_STATE_CRASHED,
					Crash: drawNonEmptyCrashMessage(rt, "deep_crash"),
				},
			}
		}

	case scenTrailerIsolation:
		// Earlier Unavailable try returns a valid boot-ID trailer; later REACHABLE
		// try returns nil (or empty/invalid) metadata so hoisting var trailer fails.
		k := rapid.IntRange(1, 3).Draw(rt, "iso_k")
		minBudget := minBudgetForAttempt(k + 1)
		if effectiveBudget < minBudget {
			rawBudget = minBudget + 200*time.Millisecond
			effectiveBudget = rawBudget
		}
		steps = make([]probeLoopStep, k+1)
		for i := range k {
			v := drawHex32(rt, i%3, "iso_boot")
			steps[i].try = probeTrySpec{
				kind:       tryUnavailable,
				trailerMD:  metadata.Pairs(propProbeBootIDHeader, v),
				trailerRaw: []string{v},
			}
			if i > 0 {
				steps[i].reread = probeRereadSpec{
					kind:  rereadRunningSameUID,
					actor: drawRunningActor(rt, "", "iso_rs"),
				}
			}
		}
		steps[k].reread = probeRereadSpec{
			kind:  rereadRunningSameUID,
			actor: drawRunningActor(rt, "", "iso_rs_last"),
		}
		var finalMD metadata.MD
		var finalRaw []string
		switch rapid.IntRange(0, 9).Draw(rt, "iso_final_md") {
		case 0, 1, 2, 3, 4, 5, 6:
			finalMD, finalRaw = nil, nil
		case 7:
			finalMD, finalRaw = metadata.MD{}, nil
		case 8:
			finalMD, finalRaw = metadata.MD{propProbeBootIDHeader: {}}, []string{}
		default:
			finalMD, finalRaw = metadata.Pairs(propProbeBootIDHeader, "invalid"), []string{"invalid"}
		}
		steps[k].try = probeTrySpec{
			kind:          tryReachable,
			reachableCode: probeReachableCodes[rapid.IntRange(0, len(probeReachableCodes)-1).Draw(rt, "iso_rc")],
			trailerMD:     finalMD,
			trailerRaw:    finalRaw,
		}

	case scenNonTransientReread:
		// Uniform sweep across all 17 non-transient re-read errors on attempts 2..4.
		k := rapid.IntRange(1, 3).Draw(rt, "nt_k")
		minBudget := minBudgetForAttempt(k + 1)
		if effectiveBudget < minBudget {
			rawBudget = minBudget + 200*time.Millisecond
			effectiveBudget = rawBudget
		}
		steps = make([]probeLoopStep, k+1)
		for i := range k {
			steps[i].try = probeTrySpec{kind: tryUnavailable}
			if i > 0 {
				steps[i].reread = probeRereadSpec{
					kind:  rereadRunningSameUID,
					actor: drawRunningActor(rt, "", "nt_rs"),
				}
			}
		}
		errSpec := probeNonTransientReadErrs[rapid.IntRange(0, len(probeNonTransientReadErrs)-1).Draw(rt, "nt_err")]
		steps[k].reread = probeRereadSpec{
			kind:    rereadNonTransientErr,
			errSpec: errSpec,
		}
		steps[k].try = probeTrySpec{kind: tryUnavailable}

	case scenNonRunningTransition:
		// Re-read leaves RUNNING on attempts 2..4, heavily exercising CRASHED
		// with non-empty crash_reason alongside all other non-RUNNING states.
		k := rapid.IntRange(1, 3).Draw(rt, "nr_k")
		minBudget := minBudgetForAttempt(k + 1)
		if effectiveBudget < minBudget {
			rawBudget = minBudget + 200*time.Millisecond
			effectiveBudget = rawBudget
		}
		steps = make([]probeLoopStep, k+1)
		for i := range k {
			steps[i].try = probeTrySpec{kind: tryUnavailable}
			if i > 0 {
				steps[i].reread = probeRereadSpec{
					kind:  rereadRunningSameUID,
					actor: drawRunningActor(rt, "", "nr_rs"),
				}
			}
		}
		uid := ""
		if rapid.Bool().Draw(rt, "nr_newuid") {
			uid = fmt.Sprintf("uid-trans-%d", k+1)
		}
		var nrActor *ateapipb.Actor
		if rapid.IntRange(0, 2).Draw(rt, "nr_crashed") == 0 {
			nrActor = &ateapipb.Actor{
				Metadata: drawActorMetadata(rt, uid, "nr_c"),
				Status: &ateapipb.ActorStatus{
					State: ateapipb.ActorState_ACTOR_STATE_CRASHED,
					Crash: drawNonEmptyCrashMessage(rt, "nr_cmsg"),
				},
			}
		} else {
			nrActor = drawNonRunningActor(rt, uid, "nr_actor")
		}
		steps[k].reread = probeRereadSpec{
			kind:  rereadNonRunning,
			actor: nrActor,
		}
		steps[k].try = probeTrySpec{kind: tryUnavailable}
	}

	var (
		mu         sync.Mutex
		reads      []recordedRead
		tries      []recordedTry
		currentUID = initUID
	)

	ctrlWrap := &probeControlWrapper{}
	ctrlWrap.onGet = func(gctx context.Context, call int, req *ateapipb.GetActorRequest) (*ateapipb.Actor, error, bool) {
		rec := recordedRead{
			start:    time.Now(),
			atespace: req.GetActor().GetAtespace(),
			name:     req.GetActor().GetName(),
		}
		rec.deadline, rec.hasDeadline = gctx.Deadline()
		finish := func() (*ateapipb.Actor, error, bool) {
			rec.end = time.Now()
			mu.Lock()
			reads = append(reads, rec)
			mu.Unlock()
			return rec.actor, rec.err, true
		}

		if call == 1 {
			if waitOrCutCtx(gctx, rec.hasDeadline, rec.deadline, initLatency, false) {
				se := status.FromContextError(gctx.Err())
				rec.err = se.Err()
				rec.wantErrCode = se.Code()
				rec.isCtxLike = true
				return finish()
			}
			rec.actor = initActor
			return finish()
		}

		stepIdx := min(call-1, len(steps)-1)
		spec := steps[stepIdx].reread
		if waitOrCutCtx(gctx, rec.hasDeadline, rec.deadline, spec.latency, spec.hang) {
			rec.err, rec.wantErrCode, rec.isCtxLike = makeCutErr(gctx, spec.cutErr, true)
			return finish()
		}

		switch spec.kind {
		case rereadRunningSameUID:
			rec.actor = drawCloneWithUID(spec.actor, currentUID)
		case rereadRunningNewUID:
			currentUID = spec.actor.GetMetadata().GetUid()
			rec.actor = spec.actor
		case rereadRunningClearUID:
			currentUID = ""
			rec.actor = spec.actor
		case rereadNonRunning:
			if spec.actor == nil {
				currentUID = ""
				rec.actor = nil
			} else {
				uid := spec.actor.GetMetadata().GetUid()
				if uid == "" && spec.actor.Metadata != nil {
					uid = currentUID
				}
				currentUID = uid
				if spec.actor.Metadata == nil {
					rec.actor = spec.actor
				} else {
					rec.actor = drawCloneWithUID(spec.actor, uid)
				}
			}
		case rereadTransientErr, rereadNonTransientErr:
			rec.err = spec.errSpec.makeErr()
			rec.wantErrCode = spec.errSpec.wantCode
			rec.transient = spec.errSpec.transient
			rec.isCtxLike = spec.errSpec.isCtxLike
		}
		return finish()
	}

	guest := &probeGuestInterceptor{}
	guest.fn = func(tctx context.Context, call int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
		rec := recordedTry{
			start:       time.Now(),
			processID:   req.GetProcessId(),
			targetActor: tctx.Value(targetActorCtxKey{}),
		}
		rec.deadline, rec.hasDeadline = tctx.Deadline()
		stepIdx := min(call-1, len(steps)-1)
		spec := steps[stepIdx].try
		rec.trailerRaw = spec.trailerRaw

		finish := func(md metadata.MD, err error) (metadata.MD, error) {
			rec.end = time.Now()
			rec.err = err
			mu.Lock()
			tries = append(tries, rec)
			mu.Unlock()
			return md, err
		}

		if waitOrCutCtx(tctx, rec.hasDeadline, rec.deadline, spec.latency, spec.hang) {
			if spec.cutUnavail {
				return finish(spec.trailerMD, status.Error(codes.Unavailable, "try unavailable at cut"))
			}
			cerr, _, _ := makeCutErr(tctx, spec.cutErr, false)
			return finish(spec.trailerMD, cerr)
		}

		switch spec.kind {
		case tryUnavailable:
			msg := spec.unavailMsg
			if msg == "" {
				msg = "guest unavailable"
			}
			return finish(spec.trailerMD, status.Error(codes.Unavailable, msg))
		case tryTLSRejected:
			rec.tlsRejected = true
			return finish(spec.trailerMD, status.Error(codes.Unavailable, propProbeRejectedCertText))
		case tryLiveCanceled:
			msg := "router canceled"
			if spec.spoofTLSMsg {
				msg = propProbeRejectedCertText
			}
			return finish(spec.trailerMD, status.Error(codes.Canceled, msg))
		case tryLiveDeadline:
			msg := "router deadline"
			if spec.spoofTLSMsg {
				msg = propProbeRejectedCertText
			}
			return finish(spec.trailerMD, status.Error(codes.DeadlineExceeded, msg))
		default:
			if spec.reachableCode == codes.OK {
				return finish(spec.trailerMD, nil)
			}
			msg := "guest " + spec.reachableCode.String()
			if spec.spoofTLSMsg {
				msg = propProbeRejectedCertText
			}
			return finish(spec.trailerMD, status.Error(spec.reachableCode, msg))
		}
	}

	srv, _, err := newProbeTestServer(guest, ctrlWrap)
	if err != nil {
		rt.Fatalf("newProbeTestServer: %v", err)
	}
	bt.Cleanup(srv.Close)
	srv.ProbeRunningBudget = rawBudget
	routerIDs := []string{"", "spiffe://cluster.local/ns/ate-env/sa/ate-env-api"}
	srv.RouterIdentity = routerIDs[rapid.IntRange(0, len(routerIDs)-1).Draw(rt, "router_id")]

	resp, callErr := srv.ProbeEnvironment(context.Background(), &ateenvv1alpha.ProbeEnvironmentRequest{Id: id, Atespace: atespace})
	retTime := time.Now()

	verifyProbeTrace(rt, probeTraceExpect{
		wantAtespace:    wantAtespace,
		wantID:          id,
		effectiveBudget: effectiveBudget,
		routerIdentity:  srv.RouterIdentity,
	}, reads, tries, resp, callErr, retTime)
}

// minBudgetForAttempt returns a comfortable minimum budget that allows fast
// attempts 1..attempt to run without hitting the budget before attempt starts.
func minBudgetForAttempt(attempt int) time.Duration {
	switch {
	case attempt <= 1:
		return 50 * time.Millisecond
	case attempt == 2:
		return 300 * time.Millisecond
	case attempt == 3:
		return 750 * time.Millisecond
	default:
		return 1350 * time.Millisecond
	}
}

type probeCancelMode string

const (
	modeExactTieReread                 probeCancelMode = "exact_tie_reread"
	modeExactTieBackoffAndTry          probeCancelMode = "exact_tie_backoff_and_try"
	modeCancelInTry                    probeCancelMode = "cancel_in_try"
	modeCancelInRereadError            probeCancelMode = "cancel_in_reread_error"
	modeCancelInRereadSuccess          probeCancelMode = "cancel_in_reread_success"
	modeDeadlineBeforeGeneral          probeCancelMode = "deadline_before_general"
	modeAlreadyCanceledInitFail        probeCancelMode = "already_canceled_init_fail"
	modeAlreadyExpiredInitFail         probeCancelMode = "already_expired_init_fail"
	modeAlreadyCanceledEntersLoop      probeCancelMode = "already_canceled_enters_loop"
	modeAlreadyExpiredEntersLoop       probeCancelMode = "already_expired_enters_loop"
	modeDeadlineBeforeExactBackoffWake probeCancelMode = "deadline_before_exact_backoff_wake"
	modeCancelInInitRead               probeCancelMode = "cancel_in_init_read"
	modeCancelInBackoff                probeCancelMode = "cancel_in_backoff"
	modeDeadlineAfterBudget            probeCancelMode = "deadline_after_budget"
)

// Keep trivial init-fail modes in the middle so rapid's edge bias exercises
// multi-subcase tie and cancellation modes heavily, and print readable names
// in shrunk failure logs.
var allProbeCancelModes = []probeCancelMode{
	modeExactTieReread,
	modeExactTieBackoffAndTry,
	modeCancelInTry,
	modeCancelInRereadError,
	modeCancelInRereadSuccess,
	modeDeadlineBeforeGeneral,
	modeAlreadyCanceledInitFail,
	modeAlreadyExpiredInitFail,
	modeAlreadyCanceledEntersLoop,
	modeAlreadyExpiredEntersLoop,
	modeDeadlineBeforeExactBackoffWake,
	modeCancelInInitRead,
	modeCancelInBackoff,
	modeDeadlineAfterBudget,
}

// TestPropProbeCancelAndTies verifies AE-31 and AE-32 caller cancellation,
// caller deadlines, and exact callerDeadline == budgetDeadline ties across
// attempts 1..4 without racing context deadline timers against time.Sleep:
// already-canceled/expired callers (both failing init and entering the loop),
// caller deadline before budget (including exact backoff wake), exact ties
// across backoff, reread (including RUNNING reread success and non-ctx error),
// and try (including tryReachable and TLS reject), mid-flight cancel across
// all four phases, and caller deadline after budget (including NotFound at
// budget deadline).
func TestPropProbeCancelAndTies(t *testing.T) {
	setDefaultRapidChecks(t, propProbeDefaultChecks)
	synctestrapid.Check(t, checkProbeCancelAndTies)
}

func checkProbeCancelAndTies(bt *testing.T, rt *rapid.T) {
	mode := rapid.SampledFrom(allProbeCancelModes).Draw(rt, "cancel_mode")
	atespace, wantAtespace, id := drawAtespaceAndID(rt)
	initUID := ""
	if rapid.Bool().Draw(rt, "has_init_uid") {
		initUID = "uid-init"
	}
	initActor := drawRunningActor(rt, initUID, "init_actor")

	var initLatency time.Duration
	if rapid.IntRange(0, 2).Draw(rt, "init_slow") != 0 {
		initLatency = time.Duration(rapid.Int64Range(10, 600).Draw(rt, "init_lat")) * time.Millisecond
	}

	targetAttempt := rapid.IntRange(1, 4).Draw(rt, "target_attempt")
	if mode == modeExactTieReread || mode == modeCancelInRereadError || mode == modeCancelInRereadSuccess {
		targetAttempt = rapid.IntRange(2, 4).Draw(rt, "target_rr_attempt")
	} else if mode == modeCancelInBackoff || mode == modeDeadlineBeforeExactBackoffWake {
		targetAttempt = rapid.IntRange(1, 3).Draw(rt, "target_bo_attempt")
	}

	var rawBudget time.Duration
	if rapid.IntRange(0, 4).Draw(rt, "use_default_budget") == 0 {
		rawBudget = time.Duration(rapid.Int64Range(-500, 0).Draw(rt, "budget_nonpos")) * time.Millisecond
	} else {
		minB := minBudgetForAttempt(targetAttempt)
		rawBudget = minB + time.Duration(rapid.Int64Range(0, 1200).Draw(rt, "budget_extra"))*time.Millisecond
	}
	effectiveBudget := rawBudget
	if effectiveBudget <= 0 {
		effectiveBudget = propProbeDefaultBudget
	}
	if minB := minBudgetForAttempt(targetAttempt); effectiveBudget < minB {
		rawBudget = minB + 100*time.Millisecond
		effectiveBudget = rawBudget
	}

	// Sub-selections drawn upfront so the test stays compact and reproducible.
	subKind := rapid.IntRange(0, 9).Draw(rt, "sub_kind")
	// Draw try Canceled/DeadlineExceeded independently of callerCtx's error so
	// returning err instead of callerContextErr(ctx) at probe.go:196 is caught.
	tryCtxCode := codes.Canceled
	if rapid.Bool().Draw(rt, "try_ctx_deadline") {
		tryCtxCode = codes.DeadlineExceeded
	}
	reachableCode := probeReachableCodes[rapid.IntRange(0, len(probeReachableCodes)-1).Draw(rt, "reach_code")]
	nonCtxErrSpec := probeNonCtxNonTransientReadErrs[rapid.IntRange(0, len(probeNonCtxNonTransientReadErrs)-1).Draw(rt, "nonctx_err")]
	var nonRunningActor *ateapipb.Actor
	if mode == modeAlreadyCanceledEntersLoop || mode == modeAlreadyExpiredEntersLoop ||
		mode == modeExactTieReread || mode == modeCancelInRereadSuccess {
		nonRunningActor = drawNonRunningActor(rt, "uid-nr-cancel", "nr_actor")
	}
	var bootMD metadata.MD
	var bootRaw []string
	if rapid.Bool().Draw(rt, "has_boot") {
		v := drawHex32(rt, 0, "boot")
		bootMD, bootRaw = metadata.Pairs(propProbeBootIDHeader, v), []string{v}
	}

	// Optional small latency on pre-target attempts for exact backoff wake calculation.
	preTryLat := make([]time.Duration, 4)
	preRRLat := make([]time.Duration, 4)
	if mode == modeDeadlineBeforeExactBackoffWake || mode == modeDeadlineBeforeGeneral || mode == modeExactTieBackoffAndTry {
		for i := range 4 {
			if rapid.Bool().Draw(rt, "pre_lat") {
				preTryLat[i] = time.Duration(rapid.Int64Range(1, 25).Draw(rt, "pt_ms")) * time.Millisecond
			}
			if i > 0 && rapid.Bool().Draw(rt, "pre_rr_lat") {
				preRRLat[i] = time.Duration(rapid.Int64Range(1, 15).Draw(rt, "pr_ms")) * time.Millisecond
			}
		}
	}

	// Compute the exact wake time after targetAttempt when needed.
	exactBackoffWakeOff := func(afterAttempt int) time.Duration {
		elapsed := initLatency
		bo := propProbeInitialBackoff
		for a := 1; a <= afterAttempt; a++ {
			if a > 1 {
				elapsed += preRRLat[a-1]
			}
			elapsed += preTryLat[a-1]
			if a < afterAttempt {
				elapsed += bo
				bo = min(bo*2, propProbeMaxBackoff)
			} else {
				elapsed += bo
			}
		}
		return elapsed
	}

	if mode == modeDeadlineBeforeExactBackoffWake {
		wakeOff := exactBackoffWakeOff(targetAttempt)
		budgetNeeded := wakeOff - initLatency + time.Duration(rapid.Int64Range(50, 500).Draw(rt, "bo_extra"))*time.Millisecond
		if effectiveBudget < budgetNeeded {
			rawBudget = budgetNeeded
			effectiveBudget = rawBudget
		}
	}
	if mode == modeExactTieBackoffAndTry && subKind < 2 {
		// Tie during backoff after targetAttempt: pick budget so backoff clamps
		// to or hits exact budgetDeadline.
		elapsed := initLatency
		bo := propProbeInitialBackoff
		for a := 1; a <= targetAttempt; a++ {
			if a > 1 {
				elapsed += preRRLat[a-1]
			}
			elapsed += preTryLat[a-1]
			if a < targetAttempt {
				elapsed += bo
				bo = min(bo*2, propProbeMaxBackoff)
			}
		}
		rem := time.Duration(rapid.Int64Range(1, int64(bo/time.Millisecond)).Draw(rt, "tie_bo_rem")) * time.Millisecond
		rawBudget = (elapsed - initLatency) + rem
		effectiveBudget = rawBudget
	}
	if mode == modeCancelInInitRead && initLatency < 20*time.Millisecond {
		initLatency = 40 * time.Millisecond
	}

	t0 := time.Now()
	var (
		callerCtx         context.Context
		callerCancel      context.CancelFunc
		hasCallerDeadline bool
		callerDeadline    time.Time
		hasCancelTime     bool
		scheduledCancelAt time.Time
		mu                sync.Mutex
		wg                sync.WaitGroup
		done              = make(chan struct{})
		doneOnce          sync.Once
		reads             []recordedRead
		tries             []recordedTry
		currentUID        = initUID
	)
	stopCancel := func() {
		doneOnce.Do(func() { close(done) })
		wg.Wait()
	}
	defer stopCancel()

	callerCtx = context.Background()
	switch mode {
	case modeAlreadyCanceledInitFail, modeAlreadyCanceledEntersLoop:
		callerCtx, callerCancel = context.WithCancel(callerCtx)
		callerCancel()
		hasCancelTime = true
		scheduledCancelAt = t0
	case modeAlreadyExpiredInitFail, modeAlreadyExpiredEntersLoop:
		hasCallerDeadline = true
		callerDeadline = t0.Add(-time.Duration(rapid.Int64Range(0, 50).Draw(rt, "exp_ms")) * time.Millisecond)
		callerCtx, callerCancel = context.WithDeadline(callerCtx, callerDeadline)
	case modeDeadlineBeforeGeneral:
		maxOff := initLatency.Milliseconds() + effectiveBudget.Milliseconds() - 1
		if maxOff < 0 {
			maxOff = 0
		}
		off := time.Duration(rapid.Int64Range(0, maxOff).Draw(rt, "dl_before_ms")) * time.Millisecond
		// Shift by 500us when room allows so a whole-ms backoff timer cannot
		// collide with callerDeadline on the exact same nanosecond.
		if off+500*time.Microsecond < initLatency+effectiveBudget {
			off += 500 * time.Microsecond
		}
		hasCallerDeadline = true
		callerDeadline = t0.Add(off)
		callerCtx, callerCancel = context.WithDeadline(callerCtx, callerDeadline)
	case modeDeadlineBeforeExactBackoffWake:
		// Use unfiredDeadlineContext so waitWithContext deterministically reaches
		// exact backoff wake without racing ctx.Done() against timer.C, exercising
		// callerContextErr's deadline check at probe.go:129 and probe.go:77-79.
		hasCallerDeadline = true
		callerDeadline = t0.Add(exactBackoffWakeOff(targetAttempt))
		callerCtx = unfiredDeadlineContext{Context: callerCtx, deadline: callerDeadline}
	case modeExactTieBackoffAndTry:
		hasCallerDeadline = true
		callerDeadline = t0.Add(initLatency + effectiveBudget)
		if subKind < 2 {
			// Exact tie during backoff: avoid timer.C vs ctx.Done() race during
			// rapid shrinking while still verifying caller wins at probe.go:129.
			callerCtx = unfiredDeadlineContext{Context: callerCtx, deadline: callerDeadline}
		} else {
			callerCtx, callerCancel = context.WithDeadline(callerCtx, callerDeadline)
		}
	case modeExactTieReread:
		hasCallerDeadline = true
		callerDeadline = t0.Add(initLatency + effectiveBudget)
		callerCtx, callerCancel = context.WithDeadline(callerCtx, callerDeadline)
	case modeDeadlineAfterBudget:
		extra := time.Duration(rapid.Int64Range(10, 1000).Draw(rt, "dl_after_ms")) * time.Millisecond
		hasCallerDeadline = true
		callerDeadline = t0.Add(initLatency + effectiveBudget + extra)
		callerCtx, callerCancel = context.WithDeadline(callerCtx, callerDeadline)
	default:
		callerCtx, callerCancel = context.WithCancel(callerCtx)
	}
	if callerCancel != nil {
		defer callerCancel()
	}

	scheduleCancelAfter := func(d time.Duration) {
		mu.Lock()
		scheduledCancelAt = time.Now().Add(d)
		hasCancelTime = true
		mu.Unlock()
		wg.Add(1)
		go func() {
			defer wg.Done()
			timer := time.NewTimer(d)
			defer timer.Stop()
			select {
			case <-done:
			case <-timer.C:
				callerCancel()
			}
		}()
	}
	cancelNow := func() {
		callerCancel()
		mu.Lock()
		hasCancelTime = true
		scheduledCancelAt = time.Now()
		mu.Unlock()
	}

	if mode == modeCancelInInitRead {
		scheduleCancelAfter(initLatency / 2)
	}

	ctrlWrap := &probeControlWrapper{}
	ctrlWrap.onGet = func(gctx context.Context, call int, req *ateapipb.GetActorRequest) (*ateapipb.Actor, error, bool) {
		rec := recordedRead{
			start:    time.Now(),
			atespace: req.GetActor().GetAtespace(),
			name:     req.GetActor().GetName(),
		}
		rec.deadline, rec.hasDeadline = gctx.Deadline()
		finish := func() (*ateapipb.Actor, error, bool) {
			rec.end = time.Now()
			mu.Lock()
			reads = append(reads, rec)
			mu.Unlock()
			return rec.actor, rec.err, true
		}

		if call == 1 {
			if mode == modeAlreadyCanceledEntersLoop || mode == modeAlreadyExpiredEntersLoop {
				// Simulate an initial read that already completed before noticing
				// caller cancellation/expiry, so ProbeEnvironment enters the loop
				// (or hits probe.go:103-111 on a non-RUNNING actor).
				if subKind < 2 {
					rec.actor = nonRunningActor
				} else {
					rec.actor = initActor
				}
				return finish()
			}
			if waitOrCutCtx(gctx, rec.hasDeadline, rec.deadline, initLatency, false) {
				se := ctxCutStatus(gctx)
				rec.err = se.Err()
				rec.wantErrCode = se.Code()
				rec.isCtxLike = true
				return finish()
			}
			rec.actor = initActor
			return finish()
		}

		// Re-read for attempt == call.
		if call < targetAttempt {
			lat := preRRLat[min(call-1, len(preRRLat)-1)]
			if waitOrCutCtx(gctx, rec.hasDeadline, rec.deadline, lat, false) {
				if mode == modeDeadlineBeforeGeneral && subKind < 3 && callerCtx.Err() != nil {
					// Return a non-transient, non-ctx-like error after caller deadline
					// expired to exercise probe.go:145 callerContextErr guard.
					rec.err = nonCtxErrSpec.makeErr()
					rec.wantErrCode = nonCtxErrSpec.wantCode
					return finish()
				}
				se := ctxCutStatus(gctx)
				rec.err = se.Err()
				rec.wantErrCode = se.Code()
				rec.isCtxLike = true
				return finish()
			}
			rec.actor = drawCloneWithUID(initActor, currentUID)
			return finish()
		}

		switch mode {
		case modeExactTieReread:
			// Wait on callerCtx.Done() so time.Now() == budgetDeadline == callerDeadline
			// and callerCtx.Err() == context.DeadlineExceeded deterministically.
			<-callerCtx.Done()
			switch {
			case subKind < 4:
				// RUNNING re-read at exact tie -> hits probe.go:169 before L172.
				currentUID = fmt.Sprintf("uid-tie-%d", call)
				rec.actor = drawCloneWithUID(initActor, currentUID)
			case subKind < 7:
				// Non-transient, non-ctx error at exact tie -> hits probe.go:145.
				rec.err = nonCtxErrSpec.makeErr()
				rec.wantErrCode = nonCtxErrSpec.wantCode
			case subKind < 9:
				se := status.FromContextError(callerCtx.Err())
				rec.err = se.Err()
				rec.wantErrCode = se.Code()
				rec.isCtxLike = true
			default:
				// Non-RUNNING re-read at exact tie -> Characterization (probe.go:160-167).
				rec.actor = nonRunningActor
			}
			return finish()

		case modeCancelInRereadError:
			if subKind < 5 {
				// Hang and cancel caller mid-reread.
				rem := time.Until(rec.deadline)
				d := max(rem/4, time.Millisecond)
				if d >= rem && rem > 1 {
					d = rem / 2
				}
				scheduleCancelAfter(d)
				<-gctx.Done()
				if subKind < 3 {
					// Non-transient, non-ctx error on canceled reread -> hits probe.go:145.
					rec.err = nonCtxErrSpec.makeErr()
					rec.wantErrCode = nonCtxErrSpec.wantCode
					return finish()
				}
				rec.err, rec.wantErrCode, rec.isCtxLike = makeCutErr(gctx, cutErrFromCtx, true)
				return finish()
			}
			// Advance slightly inside the reread before canceling so cancelAt > rr.start.
			if rem := time.Until(rec.deadline); rem > time.Millisecond {
				time.Sleep(min(10*time.Millisecond, rem/2))
			}
			cancelNow()
			rec.err = nonCtxErrSpec.makeErr()
			rec.wantErrCode = nonCtxErrSpec.wantCode
			return finish()

		case modeCancelInRereadSuccess:
			switch {
			case subKind < 4:
				// Cancel before budget deadline and return RUNNING -> hits probe.go:169.
				if rem := time.Until(rec.deadline); rem > time.Millisecond {
					time.Sleep(min(10*time.Millisecond, rem/2))
				}
				cancelNow()
				currentUID = fmt.Sprintf("uid-crun-%d", call)
				rec.actor = drawCloneWithUID(initActor, currentUID)
			case subKind < 8:
				// Wait deterministically to exact budget deadline via <-gctx.Done(),
				// cancel caller, and return RUNNING -> hits probe.go:169 before L172.
				<-gctx.Done()
				cancelNow()
				currentUID = fmt.Sprintf("uid-crun-dl-%d", call)
				rec.actor = drawCloneWithUID(initActor, currentUID)
			default:
				// Cancel and return non-RUNNING -> Characterization (probe.go:160-167).
				if rem := time.Until(rec.deadline); rem > time.Millisecond {
					time.Sleep(min(10*time.Millisecond, rem/2))
				}
				cancelNow()
				rec.actor = nonRunningActor
			}
			return finish()

		case modeDeadlineAfterBudget:
			if call == targetAttempt && subKind < 5 {
				<-gctx.Done()
				if subKind < 2 {
					// Non-ctx error at exact budget deadline -> must still return error.
					rec.err = nonCtxErrSpec.makeErr()
					rec.wantErrCode = nonCtxErrSpec.wantCode
					return finish()
				}
				cutKind := probeCutErrKind(subKind - 2) // 0:FromCtx, 1:Canceled, 2:Deadline
				if subKind == 4 {
					cutKind = cutErrWrappedCtxCanceled
				}
				rec.err, rec.wantErrCode, rec.isCtxLike = makeCutErr(gctx, cutKind, true)
				return finish()
			}
			rec.actor = drawCloneWithUID(initActor, currentUID)
			return finish()

		case modeDeadlineBeforeGeneral:
			if waitOrCutCtx(gctx, rec.hasDeadline, rec.deadline, 40*time.Millisecond, subKind >= 6) {
				if subKind%3 == 0 && callerCtx.Err() != nil {
					rec.err = nonCtxErrSpec.makeErr()
					rec.wantErrCode = nonCtxErrSpec.wantCode
					return finish()
				}
				if subKind%3 == 1 && callerCtx.Err() != nil {
					rec.actor = drawCloneWithUID(initActor, currentUID)
					return finish()
				}
				se := status.FromContextError(gctx.Err())
				rec.err = se.Err()
				rec.wantErrCode = se.Code()
				rec.isCtxLike = true
				return finish()
			}
			rec.actor = drawCloneWithUID(initActor, currentUID)
			return finish()

		default:
			var lat time.Duration
			if mode == modeDeadlineBeforeExactBackoffWake || (mode == modeExactTieBackoffAndTry && subKind < 2) {
				lat = preRRLat[min(call-1, len(preRRLat)-1)]
			}
			if waitOrCutCtx(gctx, rec.hasDeadline, rec.deadline, lat, false) {
				se := ctxCutStatus(gctx)
				rec.err = se.Err()
				rec.wantErrCode = se.Code()
				rec.isCtxLike = true
				return finish()
			}
			rec.actor = drawCloneWithUID(initActor, currentUID)
			return finish()
		}
	}

	guest := &probeGuestInterceptor{}
	guest.fn = func(tctx context.Context, call int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
		rec := recordedTry{
			start:       time.Now(),
			processID:   req.GetProcessId(),
			targetActor: tctx.Value(targetActorCtxKey{}),
			trailerRaw:  bootRaw,
		}
		rec.deadline, rec.hasDeadline = tctx.Deadline()
		finish := func(md metadata.MD, err error) (metadata.MD, error) {
			rec.end = time.Now()
			rec.err = err
			mu.Lock()
			tries = append(tries, rec)
			mu.Unlock()
			return md, err
		}

		if mode == modeAlreadyCanceledEntersLoop || mode == modeAlreadyExpiredEntersLoop {
			switch {
			case subKind < 4:
				return finish(bootMD, status.Error(codes.Unavailable, "unavail while caller done"))
			case subKind < 7:
				return finish(bootMD, status.Error(tryCtxCode, "try "+tryCtxCode.String()+" while caller done"))
			case subKind < 9:
				if reachableCode == codes.OK {
					return finish(bootMD, nil)
				}
				return finish(bootMD, status.Error(reachableCode, "guest "+reachableCode.String()))
			default:
				rec.tlsRejected = true
				return finish(bootMD, status.Error(codes.Unavailable, propProbeRejectedCertText))
			}
		}

		if call < targetAttempt {
			lat := preTryLat[min(call-1, len(preTryLat)-1)]
			if waitOrCutCtx(tctx, rec.hasDeadline, rec.deadline, lat, false) {
				if mode == modeDeadlineBeforeGeneral && callerCtx.Err() != nil {
					return finish(bootMD, status.Error(tryCtxCode, "try "+tryCtxCode.String()+" after caller deadline"))
				}
				return finish(bootMD, ctxCutStatus(tctx).Err())
			}
			return finish(bootMD, status.Error(codes.Unavailable, "pre-target unavailable"))
		}

		switch mode {
		case modeCancelInBackoff:
			if call == targetAttempt {
				rem := time.Until(t0.Add(initLatency + effectiveBudget))
				bo := propProbeInitialBackoff
				for range call - 1 {
					bo = min(bo*2, propProbeMaxBackoff)
				}
				wait := min(bo, rem)
				d := max(wait/2, time.Millisecond)
				if d >= wait && wait > 1 {
					d = wait - 1
				}
				scheduleCancelAfter(d)
			}
			return finish(bootMD, status.Error(codes.Unavailable, "unavailable before backoff cancel"))

		case modeExactTieBackoffAndTry:
			if subKind < 2 {
				// Return Unavailable before budget so backoff hits the exact tie.
				lat := preTryLat[min(call-1, len(preTryLat)-1)]
				if waitOrCutCtx(tctx, rec.hasDeadline, rec.deadline, lat, false) {
					return finish(bootMD, status.Error(codes.Unavailable, "unavailable at exact tie"))
				}
				return finish(bootMD, status.Error(codes.Unavailable, "unavailable into exact tie backoff"))
			}
			// Wait on callerCtx.Done() so time.Now() == budgetDeadline == callerDeadline
			// and callerCtx.Err() == context.DeadlineExceeded deterministically.
			<-callerCtx.Done()
			switch {
			case subKind < 4:
				return finish(bootMD, status.Error(codes.Unavailable, "unavailable at tie"))
			case subKind == 4:
				return finish(bootMD, status.Error(codes.DeadlineExceeded, "deadline at tie"))
			case subKind < 7:
				return finish(bootMD, status.Error(codes.Canceled, "canceled at tie"))
			case subKind < 9:
				// tie.try_reachable: reachable guest reply at exact deadline.
				if reachableCode == codes.OK {
					return finish(bootMD, nil)
				}
				return finish(bootMD, status.Error(reachableCode, "guest "+reachableCode.String()))
			default:
				// TLS rejection at exact deadline.
				rec.tlsRejected = true
				return finish(bootMD, status.Error(codes.Unavailable, propProbeRejectedCertText))
			}

		case modeCancelInTry:
			switch {
			case subKind < 3:
				// Hang try and cancel caller mid-try.
				rem := time.Until(rec.deadline)
				d := max(rem/3, time.Millisecond)
				if d >= rem && rem > 1 {
					d = rem - 1
				}
				scheduleCancelAfter(d)
				<-tctx.Done()
				if subKind == 0 {
					return finish(bootMD, status.Error(codes.Unavailable, "unavail on cancel hang"))
				}
				return finish(bootMD, status.Error(tryCtxCode, "try "+tryCtxCode.String()+" on cancel hang"))
			case subKind < 5:
				// Advance slightly inside the try before canceling -> hits probe.go:222.
				if rem := time.Until(rec.deadline); rem > time.Millisecond {
					time.Sleep(min(10*time.Millisecond, rem/2))
				}
				cancelNow()
				return finish(bootMD, status.Error(codes.Unavailable, "unavail on cancel"))
			case subKind < 8:
				// Advance slightly inside the try before canceling -> probe.go:208-220.
				if rem := time.Until(rec.deadline); rem > time.Millisecond {
					time.Sleep(min(10*time.Millisecond, rem/2))
				}
				cancelNow()
				if reachableCode == codes.OK {
					return finish(bootMD, nil)
				}
				return finish(bootMD, status.Error(reachableCode, "guest "+reachableCode.String()))
			default:
				// Advance slightly inside the try before canceling -> probe.go:190-193.
				if rem := time.Until(rec.deadline); rem > time.Millisecond {
					time.Sleep(min(10*time.Millisecond, rem/2))
				}
				cancelNow()
				rec.tlsRejected = true
				return finish(bootMD, status.Error(codes.Unavailable, propProbeRejectedCertText))
			}

		case modeDeadlineAfterBudget:
			if call == targetAttempt && subKind >= 5 {
				<-tctx.Done()
				switch subKind {
				case 5, 6:
					return finish(bootMD, status.Error(codes.DeadlineExceeded, "budget cut deadline"))
				case 7, 8:
					return finish(bootMD, status.Error(codes.Canceled, "budget cut canceled"))
				default:
					return finish(bootMD, status.Error(codes.Unavailable, "budget cut unavail"))
				}
			}
			return finish(bootMD, status.Error(codes.Unavailable, "unavailable"))

		case modeDeadlineBeforeExactBackoffWake:
			lat := preTryLat[min(call-1, len(preTryLat)-1)]
			if waitOrCutCtx(tctx, rec.hasDeadline, rec.deadline, lat, false) {
				return finish(bootMD, ctxCutStatus(tctx).Err())
			}
			return finish(bootMD, status.Error(codes.Unavailable, "unavailable before exact wake"))

		default:
			if waitOrCutCtx(tctx, rec.hasDeadline, rec.deadline, 30*time.Millisecond, mode == modeDeadlineBeforeGeneral && subKind >= 7) {
				if subKind%2 == 0 {
					return finish(bootMD, status.Error(codes.Unavailable, "unavailable at deadline"))
				}
				if mode == modeDeadlineBeforeGeneral && callerCtx.Err() != nil {
					return finish(bootMD, status.Error(tryCtxCode, "try "+tryCtxCode.String()+" at caller deadline"))
				}
				return finish(bootMD, ctxCutStatus(tctx).Err())
			}
			return finish(bootMD, status.Error(codes.Unavailable, "unavailable"))
		}
	}

	srv, _, err := newProbeTestServer(guest, ctrlWrap)
	if err != nil {
		rt.Fatalf("newProbeTestServer: %v", err)
	}
	bt.Cleanup(srv.Close)
	srv.ProbeRunningBudget = rawBudget
	routerIDs := []string{"", "spiffe://cluster.local/ns/ate-env/sa/ate-env-api"}
	srv.RouterIdentity = routerIDs[rapid.IntRange(0, len(routerIDs)-1).Draw(rt, "router_id")]

	resp, callErr := srv.ProbeEnvironment(callerCtx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: id, Atespace: atespace})
	retTime := time.Now()
	stopCancel()

	mu.Lock()
	cancelSet := hasCancelTime
	cancelAt := scheduledCancelAt
	mu.Unlock()

	verifyProbeTrace(rt, probeTraceExpect{
		wantAtespace:      wantAtespace,
		wantID:            id,
		effectiveBudget:   effectiveBudget,
		routerIdentity:    srv.RouterIdentity,
		hasCallerDeadline: hasCallerDeadline,
		callerDeadline:    callerDeadline,
		cancelSet:         cancelSet,
		cancelAt:          cancelAt,
	}, reads, tries, resp, callErr, retTime)
}

type unfiredDeadlineKey struct{}

// unfiredDeadlineContext reports an expired deadline while keeping Err() nil,
// deterministically exercising callerContextErr's !time.Now().Before(dl)
// fallback (probe.go:77-79) without racing Go's context deadline timer.
type unfiredDeadlineContext struct {
	context.Context
	deadline time.Time
}

func (c unfiredDeadlineContext) Deadline() (time.Time, bool) { return c.deadline, true }

func (c unfiredDeadlineContext) Value(key any) any {
	if key == (unfiredDeadlineKey{}) {
		return true
	}
	return c.Context.Value(key)
}

// TestProbeUnfiredTimerDeadlineFallbacks verifies the three unfired-timer
// deadline fallbacks (AE-26, AE-31, AE-32) outside rapid.Check so regressions
// never flake during rapid shrinking:
//  1. callerContextErr (probe.go:77-79) when callerCtx.Err() == nil at deadline.
//  2. readTimedOut (probe.go:149-151) when readCtx.Err() == nil at deadline.
//  3. budgetEndedTry (probe.go:198) when tryCtx.Err() == nil at deadline
//     for both DeadlineExceeded and Canceled.
func TestProbeUnfiredTimerDeadlineFallbacks(t *testing.T) {
	t.Run("caller_context_err_all_sites", func(t *testing.T) {
		sites := []struct {
			name string
			run  func(t *testing.T)
		}{
			{
				name: "after_backoff_loop_top",
				run: func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						guest := &probeGuestInterceptor{
							fn: func(_ context.Context, _ int, _ *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
								return nil, status.Error(codes.Unavailable, "try unavail")
							},
						}
						srv, ctrl := newSynctestProbeServer(t, guest, nil)
						seedRunningActor(t, ctrl, "e-bo")
						srv.ProbeRunningBudget = 200 * time.Millisecond

						ctx := unfiredDeadlineContext{Context: context.Background(), deadline: time.Now().Add(200 * time.Millisecond)}
						resp, err := srv.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "e-bo"})
						if resp != nil || status.Code(err) != codes.DeadlineExceeded {
							t.Fatalf("got (%+v, %v), want DeadlineExceeded", resp, err)
						}
					})
				},
			},
			{
				name: "failed_nontransient_reread",
				run: func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						ctrlWrap := &probeControlWrapper{}
						ctrlWrap.onGet = func(_ context.Context, call int, _ *ateapipb.GetActorRequest) (*ateapipb.Actor, error, bool) {
							if call == 2 {
								time.Sleep(100 * time.Millisecond)
								return nil, status.Error(codes.NotFound, "gone"), true
							}
							return nil, nil, false
						}
						guest := &probeGuestInterceptor{
							fn: func(_ context.Context, _ int, _ *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
								return nil, status.Error(codes.Unavailable, "try unavail")
							},
						}
						srv, ctrl := newSynctestProbeServer(t, guest, ctrlWrap)
						seedRunningActor(t, ctrl, "e-rr-err")
						srv.ProbeRunningBudget = 500 * time.Millisecond

						ctx := unfiredDeadlineContext{Context: context.Background(), deadline: time.Now().Add(300 * time.Millisecond)}
						resp, err := srv.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "e-rr-err"})
						if resp != nil || status.Code(err) != codes.DeadlineExceeded {
							t.Fatalf("got (%+v, %v), want DeadlineExceeded", resp, err)
						}
					})
				},
			},
			{
				name: "successful_running_reread_at_budget",
				run: func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						ctrlWrap := &probeControlWrapper{}
						ctrlWrap.onGet = func(gctx context.Context, call int, req *ateapipb.GetActorRequest) (*ateapipb.Actor, error, bool) {
							if call == 2 {
								time.Sleep(100 * time.Millisecond)
								a, err := ctrlWrap.ControlClient.GetActor(context.WithoutCancel(gctx), req)
								return a, err, true
							}
							return nil, nil, false
						}
						guest := &probeGuestInterceptor{
							fn: func(_ context.Context, _ int, _ *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
								return nil, status.Error(codes.Unavailable, "try unavail")
							},
						}
						srv, ctrl := newSynctestProbeServer(t, guest, ctrlWrap)
						seedRunningActor(t, ctrl, "e-rr-ok")
						srv.ProbeRunningBudget = 300 * time.Millisecond

						ctx := unfiredDeadlineContext{Context: context.Background(), deadline: time.Now().Add(300 * time.Millisecond)}
						resp, err := srv.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "e-rr-ok"})
						if resp != nil || status.Code(err) != codes.DeadlineExceeded {
							t.Fatalf("got (%+v, %v), want DeadlineExceeded", resp, err)
						}
					})
				},
			},
			{
				name: "try_canceled_at_caller_deadline",
				run: func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						guest := &probeGuestInterceptor{
							fn: func(_ context.Context, _ int, _ *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
								time.Sleep(100 * time.Millisecond)
								return nil, status.Error(codes.Canceled, "downstream canceled")
							},
						}
						srv, ctrl := newSynctestProbeServer(t, guest, nil)
						seedRunningActor(t, ctrl, "e-try-cancel")
						srv.ProbeRunningBudget = 100 * time.Millisecond

						ctx := unfiredDeadlineContext{Context: context.Background(), deadline: time.Now().Add(100 * time.Millisecond)}
						resp, err := srv.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "e-try-cancel"})
						if resp != nil || status.Code(err) != codes.DeadlineExceeded {
							t.Fatalf("got (%+v, %v), want DeadlineExceeded", resp, err)
						}
					})
				},
			},
			{
				name: "try_unavailable_at_caller_deadline",
				run: func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						guest := &probeGuestInterceptor{
							fn: func(_ context.Context, _ int, _ *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
								time.Sleep(100 * time.Millisecond)
								return nil, status.Error(codes.Unavailable, "try unavail")
							},
						}
						srv, ctrl := newSynctestProbeServer(t, guest, nil)
						seedRunningActor(t, ctrl, "e-try-unavail")
						srv.ProbeRunningBudget = 100 * time.Millisecond

						ctx := unfiredDeadlineContext{Context: context.Background(), deadline: time.Now().Add(100 * time.Millisecond)}
						resp, err := srv.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "e-try-unavail"})
						if resp != nil || status.Code(err) != codes.DeadlineExceeded {
							t.Fatalf("got (%+v, %v), want DeadlineExceeded", resp, err)
						}
					})
				},
			},
		}
		for _, tc := range sites {
			t.Run(tc.name, tc.run)
		}
	})

	t.Run("reread_unfired_timer_at_deadline", func(t *testing.T) {
		cases := []struct {
			name     string
			err      error
			wantCode codes.Code // codes.OK expects GUEST_PROBE_UNREACHABLE
		}{
			{name: "deadline_exceeded", err: status.Error(codes.DeadlineExceeded, "reread deadline"), wantCode: codes.OK},
			{name: "canceled", err: status.Error(codes.Canceled, "reread canceled"), wantCode: codes.OK},
			{name: "wrapped_ctx_deadline", err: fmt.Errorf("wrap: %w", context.DeadlineExceeded), wantCode: codes.OK},
			{name: "wrapped_ctx_canceled", err: fmt.Errorf("wrap: %w", context.Canceled), wantCode: codes.OK},
			{name: "not_found_not_suppressed", err: status.Error(codes.NotFound, "deleted"), wantCode: codes.NotFound},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				observedUnfired := false
				for i := range 50 {
					synctest.Test(t, func(t *testing.T) {
						ctrlWrap := &probeControlWrapper{}
						ctrlWrap.onGet = func(gctx context.Context, call int, _ *ateapipb.GetActorRequest) (*ateapipb.Actor, error, bool) {
							if call == 2 {
								if dl, ok := gctx.Deadline(); ok {
									if rem := time.Until(dl); rem > 0 {
										time.Sleep(rem)
									}
								}
								if gctx.Err() == nil {
									observedUnfired = true
								}
								return nil, tc.err, true
							}
							return nil, nil, false
						}
						guest := &probeGuestInterceptor{
							fn: func(_ context.Context, _ int, _ *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
								return nil, status.Error(codes.Unavailable, "try unavail")
							},
						}
						srv, ctrl := newSynctestProbeServer(t, guest, ctrlWrap)
						wantUID := seedRunningActor(t, ctrl, "e-rr-unfired")
						srv.ProbeRunningBudget = 500 * time.Millisecond

						resp, err := srv.ProbeEnvironment(context.Background(), &ateenvv1alpha.ProbeEnvironmentRequest{Id: "e-rr-unfired"})
						if tc.wantCode == codes.OK {
							if err != nil || resp == nil ||
								resp.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING ||
								resp.GetCrashReason() != "" ||
								resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_UNREACHABLE ||
								resp.GetUid() != wantUID ||
								resp.GetGuestBootId() != "" {
								t.Fatalf("iter %d: got (%+v, %v), want RUNNING/UNREACHABLE uid=%q empty crash/boot", i, resp, err, wantUID)
							}
						} else if resp != nil || status.Code(err) != tc.wantCode {
							t.Fatalf("iter %d: got (%+v, %v), want code %v", i, resp, err, tc.wantCode)
						}
					})
					if observedUnfired && i >= 4 {
						break
					}
				}
				if !observedUnfired {
					t.Fatalf("never observed readCtx.Err() == nil at exact deadline")
				}
			})
		}
	})

	t.Run("try_unfired_timer_at_deadline", func(t *testing.T) {
		for _, code := range []codes.Code{codes.DeadlineExceeded, codes.Canceled} {
			t.Run(code.String(), func(t *testing.T) {
				observedUnfired := false
				for i := range 50 {
					synctest.Test(t, func(t *testing.T) {
						guest := &probeGuestInterceptor{
							fn: func(tctx context.Context, _ int, _ *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
								if dl, ok := tctx.Deadline(); ok {
									if rem := time.Until(dl); rem > 0 {
										time.Sleep(rem)
									}
								}
								if tctx.Err() == nil {
									observedUnfired = true
								}
								return nil, status.Error(code, "try ended at exact budget deadline")
							},
						}
						srv, ctrl := newSynctestProbeServer(t, guest, nil)
						wantUID := seedRunningActor(t, ctrl, "e-try-unfired")
						srv.ProbeRunningBudget = 200 * time.Millisecond

						resp, err := srv.ProbeEnvironment(context.Background(), &ateenvv1alpha.ProbeEnvironmentRequest{Id: "e-try-unfired"})
						if err != nil || resp == nil ||
							resp.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING ||
							resp.GetCrashReason() != "" ||
							resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_UNREACHABLE ||
							resp.GetUid() != wantUID ||
							resp.GetGuestBootId() != "" {
							t.Fatalf("iter %d: got (%+v, %v), want RUNNING/UNREACHABLE uid=%q empty crash/boot", i, resp, err, wantUID)
						}
					})
					if observedUnfired && i >= 4 {
						break
					}
				}
				if !observedUnfired {
					t.Fatalf("never observed tryCtx.Err() == nil at exact deadline")
				}
			})
		}
	})
}

type probeConnTrackStatsHandler struct {
	opened chan struct{}
	closed chan struct{}
}

func (h *probeConnTrackStatsHandler) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}
func (h *probeConnTrackStatsHandler) HandleRPC(context.Context, stats.RPCStats) {}
func (h *probeConnTrackStatsHandler) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}
func (h *probeConnTrackStatsHandler) HandleConn(_ context.Context, s stats.ConnStats) {
	switch s.(type) {
	case *stats.ConnBegin:
		h.opened <- struct{}{}
	case *stats.ConnEnd:
		h.closed <- struct{}{}
	}
}

type probeEphemeralStubProcessServer struct {
	ateenvv1alpha.UnimplementedProcessServiceServer
	err error
}

func (s *probeEphemeralStubProcessServer) GetProcess(context.Context, *ateenvv1alpha.GetProcessRequest) (*ateenvv1alpha.Process, error) {
	return nil, s.err
}

// TestProbeClosesEphemeralRouterConn verifies AE-25 ephemeral router
// connections (RouterPoolSize == 0): ProbeEnvironment closes the per-call
// gRPC connection on return (probe.go:117) on both reachable answers and error
// exits.
func TestProbeClosesEphemeralRouterConn(t *testing.T) {
	cases := []struct {
		name     string
		guestErr error
		wantCode codes.Code
	}{
		{name: "reachable_reply", guestErr: status.Error(codes.NotFound, "no such process"), wantCode: codes.OK},
		{name: "live_canceled", guestErr: status.Error(codes.Canceled, "upstream canceled"), wantCode: codes.Canceled},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("net.Listen: %v", err)
			}
			sh := &probeConnTrackStatsHandler{
				opened: make(chan struct{}, 8),
				closed: make(chan struct{}, 8),
			}
			gsrv := grpc.NewServer(grpc.StatsHandler(sh))
			ateenvv1alpha.RegisterProcessServiceServer(gsrv, &probeEphemeralStubProcessServer{err: tc.guestErr})
			go func() { _ = gsrv.Serve(lis) }()
			t.Cleanup(gsrv.Stop)

			ctrl := fakecontrol.New()
			wantUID := seedRunningActor(t, ctrl, "ephemeral-probe")
			srv := New(ate.NewControlClient(ctrl.Client()), lis.Addr().String(), "")
			srv.RouterPoolSize = 0
			t.Cleanup(srv.Close)

			resp, err := srv.ProbeEnvironment(context.Background(), &ateenvv1alpha.ProbeEnvironmentRequest{Id: "ephemeral-probe"})
			if tc.wantCode == codes.OK {
				if err != nil || resp == nil ||
					resp.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING ||
					resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE ||
					resp.GetUid() != wantUID {
					t.Fatalf("got (%+v, %v), want RUNNING/REACHABLE uid=%q", resp, err, wantUID)
				}
			} else if resp != nil || status.Code(err) != tc.wantCode {
				t.Fatalf("got (%+v, %v), want code %v", resp, err, tc.wantCode)
			}

			select {
			case <-sh.opened:
			case <-time.After(2 * time.Second):
				t.Fatalf("router server never observed ephemeral connection open")
			}
			select {
			case <-sh.closed:
			case <-time.After(2 * time.Second):
				t.Fatalf("ephemeral router connection stayed open after ProbeEnvironment returned")
			}
		})
	}
}
