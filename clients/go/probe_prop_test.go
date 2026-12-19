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
	"flag"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/agent-substrate/env/clients/go"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"pgregory.net/rapid"
)

type fakeProbeEnvClient struct {
	ateenvv1alpha.EnvironmentServiceClient
	fn    func(ctx context.Context, req *ateenvv1alpha.ProbeEnvironmentRequest) (*ateenvv1alpha.ProbeEnvironmentResponse, error)
	calls atomic.Int64
}

func (f *fakeProbeEnvClient) ProbeEnvironment(
	ctx context.Context,
	req *ateenvv1alpha.ProbeEnvironmentRequest,
	_ ...grpc.CallOption,
) (*ateenvv1alpha.ProbeEnvironmentResponse, error) {
	f.calls.Add(1)
	return f.fn(ctx, req)
}

func newFakeProbeEnv(fn func(context.Context, *ateenvv1alpha.ProbeEnvironmentRequest) (*ateenvv1alpha.ProbeEnvironmentResponse, error)) (*env.Env, *fakeProbeEnvClient) {
	stub := &fakeProbeEnvClient{fn: fn}
	return env.NewProbeEnvForTest("team-a", "env-ae29", stub), stub
}

// okStatusErr is a non-nil error whose gRPC status code is codes.OK.
type okStatusErr struct{}

func (okStatusErr) Error() string { return "unexpected ok status error" }
func (okStatusErr) GRPCStatus() *status.Status {
	return status.New(codes.OK, "unexpected ok status error")
}

type ae29CtxKey struct{}

const ae29CtxVal = "ae29-ctx"

func checkAE29Call(callCtx context.Context, req *ateenvv1alpha.ProbeEnvironmentRequest) error {
	if callCtx.Value(ae29CtxKey{}) != ae29CtxVal {
		return fmt.Errorf("probe call dropped context value: got %v, want %q", callCtx.Value(ae29CtxKey{}), ae29CtxVal)
	}
	if req.GetId() != "env-ae29" || req.GetAtespace() != "team-a" {
		return fmt.Errorf("unexpected req id=%q atespace=%q", req.GetId(), req.GetAtespace())
	}
	return nil
}

type ae29SeedMode struct {
	doSeed bool
	uid    string
	boot   string
}

var (
	ae29IDPool   = []string{"", "u1", "u2"}
	ae29BootPool = []string{"", "b1", "b2"}
	ae29Crashes  = []string{"", "oom killed", "exit code 137"}
	ae29Statuses = []ateenvv1alpha.EnvironmentStatus{
		ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_UNSPECIFIED,
		ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RESUMING,
		ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING,
		ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDING,
		ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED,
		ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_PAUSING,
		ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_PAUSED,
		ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_CRASHED,
		ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_DELETING,
		ateenvv1alpha.EnvironmentStatus(99),
		ateenvv1alpha.EnvironmentStatus(-1),
	}
	ae29Guests = []ateenvv1alpha.GuestProbe{
		ateenvv1alpha.GuestProbe_GUEST_PROBE_UNSPECIFIED,
		ateenvv1alpha.GuestProbe_GUEST_PROBE_NOT_PROBED,
		ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE,
		ateenvv1alpha.GuestProbe_GUEST_PROBE_UNREACHABLE,
		ateenvv1alpha.GuestProbe(99),
		ateenvv1alpha.GuestProbe(-1),
	}
	ae29SeedModes = []ae29SeedMode{
		{doSeed: false},
		{doSeed: true, uid: "", boot: ""},
		{doSeed: true, uid: "u1", boot: ""},
		{doSeed: true, uid: "", boot: "b1"},
		{doSeed: true, uid: "u1", boot: "b1"},
	}
	// Every non-OK, non-NotFound gRPC status code.
	ae29OtherCodes = []codes.Code{
		codes.Canceled,
		codes.Unknown,
		codes.InvalidArgument,
		codes.DeadlineExceeded,
		codes.AlreadyExists,
		codes.PermissionDenied,
		codes.ResourceExhausted,
		codes.FailedPrecondition,
		codes.Aborted,
		codes.OutOfRange,
		codes.Unimplemented,
		codes.Internal,
		codes.Unavailable,
		codes.DataLoss,
		codes.Unauthenticated,
	}
	errAE29Plain    = errors.New("plain transport failure")
	errAE29OKStatus = okStatusErr{}
)

type ae29Outcome struct {
	// errKind:
	// 0 = ok response
	// 1 = grpc NotFound
	// 2 = bare env.ErrNotFound
	// 3 = wrapped env.ErrNotFound
	// 4 = other grpc status code (non-OK, non-NotFound)
	// 5 = plain non-gRPC error
	// 6 = non-nil error carrying codes.OK
	errKind int
	code    codes.Code
	resp    *ateenvv1alpha.ProbeEnvironmentResponse
}

func (o ae29Outcome) buildErr() error {
	switch o.errKind {
	case 1:
		return status.Error(codes.NotFound, "missing environment")
	case 2:
		return env.ErrNotFound
	case 3:
		return fmt.Errorf("wrap: %w", env.ErrNotFound)
	case 4:
		return status.Error(o.code, "rpc failure "+o.code.String())
	case 5:
		return errAE29Plain
	case 6:
		return errAE29OKStatus
	default:
		return nil
	}
}

func (o ae29Outcome) isNotFound() bool {
	return o.errKind == 1 || o.errKind == 2 || o.errKind == 3
}

func drawAE29Outcome(rt *rapid.T, label string) ae29Outcome {
	roll := rapid.IntRange(0, 99).Draw(rt, label+"_roll")
	if roll < 68 {
		return ae29Outcome{
			resp: &ateenvv1alpha.ProbeEnvironmentResponse{
				Status:      rapid.SampledFrom(ae29Statuses).Draw(rt, label+"_status"),
				CrashReason: rapid.SampledFrom(ae29Crashes).Draw(rt, label+"_crash"),
				Guest:       rapid.SampledFrom(ae29Guests).Draw(rt, label+"_guest"),
				Uid:         rapid.SampledFrom(ae29IDPool).Draw(rt, label+"_uid"),
				GuestBootId: rapid.SampledFrom(ae29BootPool).Draw(rt, label+"_boot"),
			},
		}
	}
	if roll < 77 {
		return ae29Outcome{errKind: rapid.IntRange(1, 3).Draw(rt, label+"_nf")}
	}
	if roll < 95 {
		return ae29Outcome{
			errKind: 4,
			code:    rapid.SampledFrom(ae29OtherCodes).Draw(rt, label+"_code"),
		}
	}
	if roll < 98 {
		return ae29Outcome{errKind: 5}
	}
	return ae29Outcome{errKind: 6}
}

// validateAE29MappedError checks a probe error against an independent literal
// mapping (without calling fromGRPCError). Safe to call from worker goroutines.
func validateAE29MappedError(o ae29Outcome, got error, op string) error {
	if got == nil {
		return fmt.Errorf("%s: got nil error for errKind=%d code=%v", op, o.errKind, o.code)
	}
	checkNoSentinels := func(allowed ...error) error {
		all := []error{
			env.ErrNotFound,
			env.ErrPermissionDenied,
			env.ErrFailedPrecondition,
			env.ErrInvalidArgument,
			env.ErrProcessExited,
		}
		for _, s := range all {
			ok := false
			for _, a := range allowed {
				if s == a {
					ok = true
					break
				}
			}
			if !ok && errors.Is(got, s) {
				return fmt.Errorf("%s: error %v unexpectedly matched sentinel %v", op, got, s)
			}
		}
		return nil
	}
	switch o.errKind {
	case 1:
		if !errors.Is(got, env.ErrNotFound) || status.Code(got) != codes.NotFound {
			return fmt.Errorf("%s: got %v (code %v), want ErrNotFound / NotFound", op, got, status.Code(got))
		}
		return checkNoSentinels(env.ErrNotFound)
	case 2, 3:
		if !errors.Is(got, env.ErrNotFound) {
			return fmt.Errorf("%s: got %v, want errors.Is(_, ErrNotFound)", op, got)
		}
		return checkNoSentinels(env.ErrNotFound)
	case 4:
		if status.Code(got) != o.code {
			return fmt.Errorf("%s: code = %v, want %v (err=%v)", op, status.Code(got), o.code, got)
		}
		switch o.code {
		case codes.PermissionDenied:
			if !errors.Is(got, env.ErrPermissionDenied) {
				return fmt.Errorf("%s: got %v, want ErrPermissionDenied", op, got)
			}
			return checkNoSentinels(env.ErrPermissionDenied)
		case codes.FailedPrecondition:
			if !errors.Is(got, env.ErrFailedPrecondition) {
				return fmt.Errorf("%s: got %v, want ErrFailedPrecondition", op, got)
			}
			return checkNoSentinels(env.ErrFailedPrecondition)
		case codes.InvalidArgument:
			if !errors.Is(got, env.ErrInvalidArgument) {
				return fmt.Errorf("%s: got %v, want ErrInvalidArgument", op, got)
			}
			return checkNoSentinels(env.ErrInvalidArgument)
		default:
			return checkNoSentinels()
		}
	case 5:
		if !errors.Is(got, errAE29Plain) {
			return fmt.Errorf("%s: got %v, want wrapped errAE29Plain", op, got)
		}
		return checkNoSentinels()
	case 6:
		if !errors.Is(got, errAE29OKStatus) || status.Code(got) != codes.OK {
			return fmt.Errorf("%s: got %v (code %v), want wrapped errAE29OKStatus", op, got, status.Code(got))
		}
		return checkNoSentinels()
	}
	return nil
}

func checkAE29MappedError(rt *rapid.T, o ae29Outcome, got error, op string) {
	rt.Helper()
	if err := validateAE29MappedError(o, got, op); err != nil {
		rt.Fatal(err)
	}
}

func checkAE29ConcurrentFinalIdentity(
	rt *rapid.T,
	seedUID, seedBoot, finalUID, finalBoot string,
	delivered [][2]string,
) {
	rt.Helper()
	hasNonEmptyUID := seedUID != ""
	hasFinalUID := seedUID == finalUID && finalUID != ""
	hasBootForFinal := false
	hasBootForEmpty := false
	hasExactFinalPair := seedBoot == finalBoot && finalBoot != ""
	hasEmptyUIDBoot := false

	for _, pair := range delivered {
		u, b := pair[0], pair[1]
		if u != "" {
			hasNonEmptyUID = true
		}
		if finalUID != "" && u == finalUID {
			hasFinalUID = true
		}
		if b != "" {
			if u == finalUID {
				hasBootForFinal = true
			}
			if u == "" {
				hasBootForEmpty = true
			}
			if finalBoot != "" && b == finalBoot {
				if u == finalUID {
					hasExactFinalPair = true
				}
				if u == "" {
					hasEmptyUIDBoot = true
				}
			}
		}
	}

	if seedUID != "" {
		if finalUID != seedUID {
			rt.Fatalf("seeded uid mutated: got %q, want %q", finalUID, seedUID)
		}
	} else if hasNonEmptyUID {
		if finalUID == "" || !hasFinalUID {
			rt.Fatalf("finalUID=%q missing from delivered non-empty uids %v", finalUID, delivered)
		}
	} else if finalUID != "" {
		rt.Fatalf("finalUID=%q with no non-empty uid delivered", finalUID)
	}

	if seedBoot != "" {
		if finalBoot != seedBoot {
			rt.Fatalf("seeded boot mutated: got %q, want %q", finalBoot, seedBoot)
		}
		return
	}
	if finalBoot == "" {
		if finalUID == "" && hasBootForEmpty {
			rt.Fatalf("finalBoot empty despite delivered boot with empty uid: %v", delivered)
		}
		if finalUID != "" && hasBootForFinal {
			rt.Fatalf("finalBoot empty despite delivered boot matching finalUID=%q: %v", finalUID, delivered)
		}
		return
	}
	if !hasExactFinalPair && !(seedUID == "" && hasEmptyUIDBoot) {
		rt.Fatalf("finalBoot=%q invalid for seed=(%q,%q) finalUID=%q delivered=%v",
			finalBoot, seedUID, seedBoot, finalUID, delivered)
	}
}

// TestPropAE29EnvIdentityAndIsAlive verifies AE-29 for Go Env:
// literal anchor sequences, exhaustive status/guest and error matrices,
// sequential identity latching and non-stickiness, concurrent safety under
// -race, and atomic uid/guestBootID latching. Sets -rapid.checks to 500 by
// default when left at rapid's default value.
func TestPropAE29EnvIdentityAndIsAlive(t *testing.T) {
	if f := flag.Lookup("rapid.checks"); f != nil && f.Value.String() == f.DefValue {
		prev := f.Value.String()
		if err := f.Value.Set("500"); err != nil {
			t.Fatalf("set rapid.checks: %v", err)
		}
		t.Cleanup(func() { _ = f.Value.Set(prev) })
	}

	t.Run("anchors", func(t *testing.T) {
		ctx := context.WithValue(t.Context(), ae29CtxKey{}, ae29CtxVal)
		type step struct {
			op        string // "probe" or "is_alive"
			outcome   ae29Outcome
			wantAlive bool
			wantErr   bool
			wantUID   string
			wantBoot  string
		}
		okResp := func(st ateenvv1alpha.EnvironmentStatus, g ateenvv1alpha.GuestProbe, u, b string) ae29Outcome {
			return ae29Outcome{
				resp: &ateenvv1alpha.ProbeEnvironmentResponse{
					Status:      st,
					Guest:       g,
					Uid:         u,
					GuestBootId: b,
				},
			}
		}
		run := ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING
		susp := ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED
		reach := ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE
		notProbed := ateenvv1alpha.GuestProbe_GUEST_PROBE_NOT_PROBED
		unreach := ateenvv1alpha.GuestProbe_GUEST_PROBE_UNREACHABLE

		cases := []struct {
			name  string
			steps []step
		}{
			{
				name: "empty_uid_does_not_latch_boot_after_uid_kept",
				steps: []step{
					{"is_alive", okResp(run, notProbed, "u1", ""), true, false, "u1", ""},
					{"is_alive", okResp(run, reach, "", "b1"), true, false, "u1", ""},
					{"is_alive", okResp(run, reach, "u1", "b2"), true, false, "u1", "b2"},
					{"is_alive", okResp(run, reach, "u1", "b1"), false, false, "u1", "b2"},
				},
			},
			{
				name: "empty_uid_latches_boot_before_uid_then_mismatches_empty_uid",
				steps: []step{
					{"probe", okResp(run, reach, "", "b1"), false, false, "", "b1"},
					{"is_alive", okResp(run, reach, "", "b2"), false, false, "", "b1"},
					{"is_alive", okResp(run, reach, "u1", "b1"), true, false, "u1", "b1"},
					{"is_alive", okResp(run, reach, "", "b2"), false, false, "u1", "b1"},
				},
			},
			{
				name: "replacement_after_suspend_does_not_poison_boot_and_non_sticky",
				steps: []step{
					{"is_alive", okResp(susp, notProbed, "u1", ""), true, false, "u1", ""},
					{"is_alive", okResp(run, reach, "u2", "b2"), false, false, "u1", ""},
					{"is_alive", okResp(run, reach, "u1", "b1"), true, false, "u1", "b1"},
				},
			},
			{
				name: "suspended_unreachable_and_errors_keep_identity",
				steps: []step{
					{"is_alive", okResp(run, reach, "u1", "b1"), true, false, "u1", "b1"},
					{"is_alive", okResp(susp, unreach, "u1", "b1"), false, false, "u1", "b1"},
					{"is_alive", ae29Outcome{errKind: 1}, false, false, "u1", "b1"},
					{"is_alive", ae29Outcome{errKind: 4, code: codes.AlreadyExists}, false, true, "u1", "b1"},
					{"is_alive", okResp(run, reach, "u1", "b1"), true, false, "u1", "b1"},
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var cur ae29Outcome
				e, _ := newFakeProbeEnv(func(callCtx context.Context, req *ateenvv1alpha.ProbeEnvironmentRequest) (*ateenvv1alpha.ProbeEnvironmentResponse, error) {
					if err := checkAE29Call(callCtx, req); err != nil {
						return nil, err
					}
					if err := cur.buildErr(); err != nil {
						return nil, err
					}
					return proto.Clone(cur.resp).(*ateenvv1alpha.ProbeEnvironmentResponse), nil
				})
				for i, stp := range tc.steps {
					cur = stp.outcome
					if stp.op == "probe" {
						_, err := e.Probe(ctx)
						if (err != nil) != stp.wantErr {
							t.Fatalf("step %d Probe err = %v, wantErr=%v", i, err, stp.wantErr)
						}
					} else {
						alive, err := e.IsAlive(ctx)
						if (err != nil) != stp.wantErr {
							t.Fatalf("step %d IsAlive err = %v, wantErr=%v", i, err, stp.wantErr)
						}
						if alive != stp.wantAlive {
							t.Fatalf("step %d IsAlive = %v, want %v", i, alive, stp.wantAlive)
						}
					}
					gotUID, gotBoot := env.EnvIdentityForTest(e)
					if gotUID != stp.wantUID || gotBoot != stp.wantBoot {
						t.Fatalf("step %d identity = (%q, %q), want (%q, %q)", i, gotUID, gotBoot, stp.wantUID, stp.wantBoot)
					}
				}
			})
		}
	})

	t.Run("matrix", func(t *testing.T) {
		ctx := context.WithValue(t.Context(), ae29CtxKey{}, ae29CtxVal)
		for _, st := range ae29Statuses {
			for _, g := range ae29Guests {
				resp := &ateenvv1alpha.ProbeEnvironmentResponse{
					Status:      st,
					Guest:       g,
					Uid:         "u1",
					GuestBootId: "b1",
				}
				e, _ := newFakeProbeEnv(func(callCtx context.Context, req *ateenvv1alpha.ProbeEnvironmentRequest) (*ateenvv1alpha.ProbeEnvironmentResponse, error) {
					if err := checkAE29Call(callCtx, req); err != nil {
						return nil, err
					}
					return proto.Clone(resp).(*ateenvv1alpha.ProbeEnvironmentResponse), nil
				})
				alive, err := e.IsAlive(ctx)
				if err != nil {
					t.Fatalf("(%v, %v): unexpected err %v", st, g, err)
				}
				wantAlive := st != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_CRASHED &&
					st != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_DELETING &&
					g != ateenvv1alpha.GuestProbe_GUEST_PROBE_UNREACHABLE
				if alive != wantAlive {
					t.Fatalf("(%v, %v): IsAlive = %v, want %v", st, g, alive, wantAlive)
				}
			}
		}

		errCases := []ae29Outcome{
			{errKind: 1},
			{errKind: 2},
			{errKind: 3},
			{errKind: 5},
			{errKind: 6},
		}
		for _, c := range ae29OtherCodes {
			errCases = append(errCases, ae29Outcome{errKind: 4, code: c})
		}
		for _, o := range errCases {
			e, _ := newFakeProbeEnv(func(callCtx context.Context, req *ateenvv1alpha.ProbeEnvironmentRequest) (*ateenvv1alpha.ProbeEnvironmentResponse, error) {
				if err := checkAE29Call(callCtx, req); err != nil {
					return nil, err
				}
				return nil, o.buildErr()
			})
			got, probeErr := e.Probe(ctx)
			if got != nil {
				t.Fatalf("errKind=%d code=%v Probe returned non-nil resp %+v", o.errKind, o.code, got)
			}
			if err := validateAE29MappedError(o, probeErr, "matrix Probe"); err != nil {
				t.Fatal(err)
			}
			alive, aliveErr := e.IsAlive(ctx)
			if o.isNotFound() {
				if alive || aliveErr != nil {
					t.Fatalf("errKind=%d IsAlive = (%v, %v), want (false, nil)", o.errKind, alive, aliveErr)
				}
			} else {
				if alive {
					t.Fatalf("errKind=%d code=%v IsAlive returned true", o.errKind, o.code)
				}
				if err := validateAE29MappedError(o, aliveErr, "matrix IsAlive"); err != nil {
					t.Fatal(err)
				}
			}
		}
	})

	t.Run("sequential", func(t *testing.T) {
		rapid.Check(t, func(rt *rapid.T) {
			ctx := context.WithValue(context.Background(), ae29CtxKey{}, ae29CtxVal)
			seed := rapid.SampledFrom(ae29SeedModes).Draw(rt, "seed")
			nSteps := rapid.IntRange(1, 16).Draw(rt, "n_steps")

			var cur ae29Outcome
			var reqErr error
			e, stub := newFakeProbeEnv(func(callCtx context.Context, req *ateenvv1alpha.ProbeEnvironmentRequest) (*ateenvv1alpha.ProbeEnvironmentResponse, error) {
				if err := checkAE29Call(callCtx, req); err != nil {
					reqErr = err
				}
				if err := cur.buildErr(); err != nil {
					return nil, err
				}
				return proto.Clone(cur.resp).(*ateenvv1alpha.ProbeEnvironmentResponse), nil
			})

			var modelUID, modelBoot string
			if seed.doSeed {
				cur = ae29Outcome{
					resp: &ateenvv1alpha.ProbeEnvironmentResponse{
						Status:      ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING,
						Guest:       ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE,
						Uid:         seed.uid,
						GuestBootId: seed.boot,
					},
				}
				if _, err := e.Probe(ctx); err != nil {
					rt.Fatalf("seed Probe: %v", err)
				}
				modelUID, modelBoot = seed.uid, seed.boot
				gotUID, gotBoot := env.EnvIdentityForTest(e)
				if gotUID != modelUID || gotBoot != modelBoot {
					rt.Fatalf("after seed: got (%q, %q), want (%q, %q)", gotUID, gotBoot, modelUID, modelBoot)
				}
			}

			for i := range nSteps {
				useIsAlive := rapid.Bool().Draw(rt, fmt.Sprintf("alive_%d", i))
				cur = drawAE29Outcome(rt, fmt.Sprintf("step_%d", i))
				callsBefore := stub.calls.Load()

				if useIsAlive {
					alive, err := e.IsAlive(ctx)
					if stub.calls.Load() != callsBefore+1 {
						rt.Fatalf("step %d IsAlive: call delta = %d, want 1", i, stub.calls.Load()-callsBefore)
					}
					if reqErr != nil {
						rt.Fatalf("step %d IsAlive: %v", i, reqErr)
					}
					if cur.errKind != 0 {
						if cur.isNotFound() {
							if alive || err != nil {
								rt.Fatalf("step %d IsAlive(NotFound kind=%d) = (%v, %v), want (false, nil)", i, cur.errKind, alive, err)
							}
						} else {
							if alive {
								rt.Fatalf("step %d IsAlive(errKind=%d code=%v) returned true", i, cur.errKind, cur.code)
							}
							checkAE29MappedError(rt, cur, err, fmt.Sprintf("step %d IsAlive", i))
						}
					} else {
						if err != nil {
							rt.Fatalf("step %d IsAlive: unexpected err %v", i, err)
						}
						u, b := cur.resp.GetUid(), cur.resp.GetGuestBootId()
						if modelUID == "" && u != "" {
							modelUID = u
						}
						uidMismatch := modelUID != "" && u != "" && u != modelUID
						if modelBoot == "" && b != "" && (modelUID == "" || u == modelUID) {
							modelBoot = b
						}
						bootMismatch := modelBoot != "" && b != "" && b != modelBoot
						deadStatus := cur.resp.GetStatus() == ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_CRASHED ||
							cur.resp.GetStatus() == ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_DELETING
						deadGuest := cur.resp.GetGuest() == ateenvv1alpha.GuestProbe_GUEST_PROBE_UNREACHABLE
						wantAlive := !uidMismatch && !bootMismatch && !deadStatus && !deadGuest
						if alive != wantAlive {
							rt.Fatalf("step %d IsAlive = %v, want %v (resp=%+v model=(%q,%q))", i, alive, wantAlive, cur.resp, modelUID, modelBoot)
						}
					}
				} else {
					got, err := e.Probe(ctx)
					if stub.calls.Load() != callsBefore+1 {
						rt.Fatalf("step %d Probe: call delta = %d, want 1", i, stub.calls.Load()-callsBefore)
					}
					if reqErr != nil {
						rt.Fatalf("step %d Probe: %v", i, reqErr)
					}
					if cur.errKind != 0 {
						if got != nil {
							rt.Fatalf("step %d Probe: got non-nil resp %+v with error %v", i, got, err)
						}
						checkAE29MappedError(rt, cur, err, fmt.Sprintf("step %d Probe", i))
					} else {
						if err != nil {
							rt.Fatalf("step %d Probe: unexpected err %v", i, err)
						}
						if !proto.Equal(got, cur.resp) {
							rt.Fatalf("step %d Probe = %+v, want %+v", i, got, cur.resp)
						}
						u, b := cur.resp.GetUid(), cur.resp.GetGuestBootId()
						if modelUID == "" && u != "" {
							modelUID = u
						}
						if modelBoot == "" && b != "" && (modelUID == "" || u == modelUID) {
							modelBoot = b
						}
					}
				}

				gotUID, gotBoot := env.EnvIdentityForTest(e)
				if gotUID != modelUID || gotBoot != modelBoot {
					rt.Fatalf("step %d identity = (%q, %q), want (%q, %q)", i, gotUID, gotBoot, modelUID, modelBoot)
				}
			}
		})
	})

	t.Run("concurrent", func(t *testing.T) {
		rapid.Check(t, func(rt *rapid.T) {
			ctx := context.WithValue(context.Background(), ae29CtxKey{}, ae29CtxVal)
			seed := rapid.SampledFrom(ae29SeedModes).Draw(rt, "seed")
			workers := rapid.IntRange(2, 10).Draw(rt, "workers")
			perWorker := rapid.IntRange(1, 5).Draw(rt, "per_worker")
			total := workers * perWorker

			outcomes := make([]ae29Outcome, total)
			useAlive := make([]bool, total)
			for i := range total {
				outcomes[i] = drawAE29Outcome(rt, fmt.Sprintf("op_%d", i))
				useAlive[i] = rapid.Bool().Draw(rt, fmt.Sprintf("alive_%d", i))
			}

			var (
				mu        sync.Mutex
				delivered [][2]string
				seeding   atomic.Bool
				firstErr  atomic.Pointer[error]
			)
			fail := func(err error) {
				firstErr.CompareAndSwap(nil, &err)
			}
			seeding.Store(true)

			type idxKey struct{}
			e, stub := newFakeProbeEnv(func(callCtx context.Context, req *ateenvv1alpha.ProbeEnvironmentRequest) (*ateenvv1alpha.ProbeEnvironmentResponse, error) {
				if err := checkAE29Call(callCtx, req); err != nil {
					fail(err)
				}
				if seeding.Load() {
					return &ateenvv1alpha.ProbeEnvironmentResponse{
						Status:      ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING,
						Guest:       ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE,
						Uid:         seed.uid,
						GuestBootId: seed.boot,
					}, nil
				}
				idx, ok := callCtx.Value(idxKey{}).(int)
				if !ok {
					err := errors.New("probe call dropped op index context value")
					fail(err)
					return nil, err
				}
				o := outcomes[idx]
				if err := o.buildErr(); err != nil {
					return nil, err
				}
				mu.Lock()
				delivered = append(delivered, [2]string{o.resp.GetUid(), o.resp.GetGuestBootId()})
				mu.Unlock()
				return proto.Clone(o.resp).(*ateenvv1alpha.ProbeEnvironmentResponse), nil
			})

			var seedCalls int64
			if seed.doSeed {
				if _, err := e.Probe(ctx); err != nil {
					rt.Fatalf("seed Probe: %v", err)
				}
				seedCalls = 1
			}
			seeding.Store(false)

			start := make(chan struct{})
			aliveResults := make([]bool, total)
			var (
				wg       sync.WaitGroup
				obsMu    sync.Mutex
				obsUID   = seed.uid
				obsBoot  = seed.boot
				observed [][2]string
			)

			for w := range workers {
				wg.Add(1)
				go func(worker int) {
					defer wg.Done()
					<-start
					for k := range perWorker {
						idx := worker*perWorker + k
						o := outcomes[idx]
						cctx := context.WithValue(ctx, idxKey{}, idx)
						if useAlive[idx] {
							alive, err := e.IsAlive(cctx)
							if o.errKind != 0 {
								if o.isNotFound() {
									if alive || err != nil {
										fail(fmt.Errorf("op %d IsAlive(NotFound) = (%v, %v)", idx, alive, err))
									}
								} else {
									if alive {
										fail(fmt.Errorf("op %d IsAlive(errKind=%d code=%v) returned true", idx, o.errKind, o.code))
									}
									if verr := validateAE29MappedError(o, err, fmt.Sprintf("op %d IsAlive", idx)); verr != nil {
										fail(verr)
									}
								}
							} else if err != nil {
								fail(fmt.Errorf("op %d IsAlive unexpected err: %v", idx, err))
							} else {
								aliveResults[idx] = alive
							}
						} else {
							got, err := e.Probe(cctx)
							if o.errKind != 0 {
								if got != nil {
									fail(fmt.Errorf("op %d Probe returned non-nil resp %+v with error %v", idx, got, err))
								}
								if verr := validateAE29MappedError(o, err, fmt.Sprintf("op %d Probe", idx)); verr != nil {
									fail(verr)
								}
							} else if err != nil {
								fail(fmt.Errorf("op %d Probe unexpected err: %v", idx, err))
							} else if !proto.Equal(got, o.resp) {
								fail(fmt.Errorf("op %d Probe = %+v, want %+v", idx, got, o.resp))
							}
						}
						obsMu.Lock()
						u, b := env.EnvIdentityForTest(e)
						observed = append(observed, [2]string{u, b})
						if obsUID == "" && u != "" {
							obsUID = u
						} else if obsUID != "" && u != obsUID {
							prev := obsUID
							obsMu.Unlock()
							fail(fmt.Errorf("uid mutated from %q to %q", prev, u))
							return
						}
						if obsBoot == "" && b != "" {
							obsBoot = b
						} else if obsBoot != "" && b != obsBoot {
							prev := obsBoot
							obsMu.Unlock()
							fail(fmt.Errorf("boot mutated from %q to %q", prev, b))
							return
						}
						obsMu.Unlock()
					}
				}(w)
			}
			close(start)
			wg.Wait()

			if ep := firstErr.Load(); ep != nil {
				rt.Fatalf("concurrent worker failure: %v", *ep)
			}
			if stub.calls.Load() != seedCalls+int64(total) {
				rt.Fatalf("calls = %d, want %d", stub.calls.Load(), seedCalls+int64(total))
			}
			finalUID, finalBoot := env.EnvIdentityForTest(e)
			checkAE29ConcurrentFinalIdentity(rt, seed.uid, seed.boot, finalUID, finalBoot, delivered)

			// Verify atomic (uid, guestBootID) updates: an intermediate state
			// (u != "", b == "") is only reachable when seeded or delivered with
			// empty boot for u.
			hasEmptyBootFor := func(u string) bool {
				if seed.uid == u && seed.boot == "" {
					return true
				}
				for _, pair := range delivered {
					if pair[0] == u && pair[1] == "" {
						return true
					}
				}
				return false
			}
			for _, stPair := range observed {
				if stPair[0] != "" && stPair[1] == "" && !hasEmptyBootFor(stPair[0]) {
					rt.Fatalf("observed non-atomic identity (%q, \"\") with seed=(%q,%q) delivered=%v",
						stPair[0], seed.uid, seed.boot, delivered)
				}
			}

			hasExactFinalPair := false
			for _, pair := range delivered {
				if pair[0] == finalUID && pair[1] == finalBoot {
					hasExactFinalPair = true
					break
				}
			}
			uidOnlyWindowPossible := seed.boot == "" && finalUID != "" && finalBoot != "" && hasExactFinalPair && hasEmptyBootFor(finalUID)
			for i, o := range outcomes {
				if !useAlive[i] || o.errKind != 0 {
					continue
				}
				alive := aliveResults[i]
				u, b := o.resp.GetUid(), o.resp.GetGuestBootId()
				deadStatus := o.resp.GetStatus() == ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_CRASHED ||
					o.resp.GetStatus() == ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_DELETING
				deadGuest := o.resp.GetGuest() == ateenvv1alpha.GuestProbe_GUEST_PROBE_UNREACHABLE
				switch {
				case u != "" && u != finalUID, deadStatus, deadGuest:
					if alive {
						rt.Fatalf("op %d IsAlive = true, want false (resp=%+v final=(%q,%q))", i, o.resp, finalUID, finalBoot)
					}
				case b != "" && finalBoot != "" && b != finalBoot:
					if (u == finalUID || finalUID == "" || seed.boot != "" || !uidOnlyWindowPossible) && alive {
						rt.Fatalf("op %d IsAlive = true, want false for boot mismatch (resp=%+v seed=(%q,%q) final=(%q,%q))",
							i, o.resp, seed.uid, seed.boot, finalUID, finalBoot)
					}
				default:
					if !alive {
						rt.Fatalf("op %d IsAlive = false, want true (resp=%+v final=(%q,%q))", i, o.resp, finalUID, finalBoot)
					}
				}
			}
		})
	})

	t.Run("atomicity", func(t *testing.T) {
		ctx := context.WithValue(t.Context(), ae29CtxKey{}, ae29CtxVal)
		type slotKey struct{}
		resps := [2]*ateenvv1alpha.ProbeEnvironmentResponse{
			{
				Status:      ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING,
				Guest:       ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE,
				Uid:         "u1",
				GuestBootId: "b1",
			},
			{
				Status:      ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING,
				Guest:       ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE,
				Uid:         "",
				GuestBootId: "b2",
			},
		}
		for iter := range 1000 {
			e, _ := newFakeProbeEnv(func(callCtx context.Context, req *ateenvv1alpha.ProbeEnvironmentRequest) (*ateenvv1alpha.ProbeEnvironmentResponse, error) {
				if err := checkAE29Call(callCtx, req); err != nil {
					return nil, err
				}
				slot, ok := callCtx.Value(slotKey{}).(int)
				if !ok {
					return nil, errors.New("probe call dropped slot context value")
				}
				return proto.Clone(resps[slot]).(*ateenvv1alpha.ProbeEnvironmentResponse), nil
			})
			start := make(chan struct{})
			var (
				callWG    sync.WaitGroup
				readerWG  sync.WaitGroup
				alive     [2]bool
				errs      [2]error
				splitSeen atomic.Bool
				done      atomic.Bool
			)
			for i := range 2 {
				slot := (i + iter) % 2
				callWG.Add(1)
				go func(s int) {
					defer callWG.Done()
					<-start
					alive[s], errs[s] = e.IsAlive(context.WithValue(ctx, slotKey{}, s))
				}(slot)
			}
			readerWG.Add(1)
			go func() {
				defer readerWG.Done()
				<-start
				for !done.Load() {
					u, b := env.EnvIdentityForTest(e)
					if u != "" && b == "" {
						splitSeen.Store(true)
						return
					}
					if u != "" && b != "" {
						return
					}
				}
			}()
			close(start)
			callWG.Wait()
			done.Store(true)
			readerWG.Wait()

			if errs[0] != nil || errs[1] != nil {
				t.Fatalf("iter %d unexpected errs: %v, %v", iter, errs[0], errs[1])
			}
			if splitSeen.Load() {
				t.Fatalf("iter %d observed non-atomic (\"u1\", \"\") between uid and guestBootID latches", iter)
			}
			if alive[0] == alive[1] {
				u, b := env.EnvIdentityForTest(e)
				t.Fatalf("iter %d linearizability violation: (u1,b1) alive=%v and (\"\",b2) alive=%v, final=(%q,%q)",
					iter, alive[0], alive[1], u, b)
			}
		}
	})
}
