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

package ate_test

import (
	"fmt"
	"testing"

	"github.com/gke-labs/env-rl/internal/ate"
	"github.com/gke-labs/env-rl/internal/internaltest/fakecontrol"
	"github.com/gke-labs/env-rl/internal/internaltest/fakerouter"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/status"
	"pgregory.net/rapid"
)

// TestDeleteClosesPooledGuestConn checks the guest connection pool of
// ate.Client across Delete and DeleteWithUID, the eviction that the MCP fix
// of AE-48 relies on. Over 2 atespaces x 2 ids, the same ids in both, with
// the default atespace named both "" and ate.DefaultAtespace, it draws
// DialGuest, Delete, DeleteWithUID with the actor's uid, DeleteWithUID with
// "", DeleteWithUID with a stale uid, and each of the three deletes failing
// with an error the fake control plane injects. The oracle is a model of the
// pool keyed by the normalized (atespace, id):
//
//   - DialGuest of a pooled key returns the pooled conn, and of any other key
//     a conn it never returned before.
//   - A delete that succeeds shuts down the conn pooled for that key and
//     forgets it. A delete that fails (stale uid, or an injected Unavailable,
//     ResourceExhausted, Internal, DeadlineExceeded or FailedPrecondition)
//     keeps it, since the actor stays.
//   - After every action, each pooled conn is not shut down and is what
//     DialGuest returns for both spellings of its atespace, and each evicted
//     conn stays shut down.
func TestDeleteClosesPooledGuestConn(t *testing.T) {
	control := fakecontrol.New()
	controlAddr, stopControl, err := control.Serve()
	if err != nil {
		t.Fatalf("starting fake control plane: %v", err)
	}
	t.Cleanup(stopControl)
	router := fakerouter.New()
	routerAddr, stopRouter := router.Serve()
	t.Cleanup(stopRouter)
	ctx := t.Context()

	// Each spelling of an atespace, with the name the pool keys it by.
	atespaces := []struct{ arg, norm string }{
		{"", ate.DefaultAtespace},
		{ate.DefaultAtespace, ate.DefaultAtespace},
		{"team-b", "team-b"},
	}
	run := 0
	rapid.Check(t, func(rt *rapid.T) {
		// The fake control plane outlives a run, so each run uses its own ids.
		run++
		ids := []string{fmt.Sprintf("r%d-web-1", run), fmt.Sprintf("r%d-web-2", run)}
		client, err := ate.New(ate.Options{ControlAddr: controlAddr, RouterAddr: routerAddr, SkipVerify: true})
		if err != nil {
			rt.Fatalf("creating client: %v", err)
		}
		defer client.Close()

		uids := map[string]string{} // normalized key -> uid of the live actor
		create := func(norm, id string) {
			actor, err := client.Create(ctx, ate.CreateOptions{ID: id, Template: "default-template", Atespace: norm})
			if err != nil {
				rt.Fatalf("creating %s/%s: %v", norm, id, err)
			}
			if actor.GetMetadata().GetUid() == "" {
				rt.Fatalf("created %s/%s without a uid", norm, id)
			}
			uids[norm+"/"+id] = actor.GetMetadata().GetUid()
		}
		for _, norm := range []string{ate.DefaultAtespace, "team-b"} {
			for _, id := range ids {
				create(norm, id)
			}
		}

		pool := map[string]*grpc.ClientConn{} // model: normalized key -> pooled conn
		seen := map[*grpc.ClientConn]bool{}   // every conn DialGuest returned
		var evicted []*grpc.ClientConn
		draw := func(rt *rapid.T) (arg, norm, id string) {
			a := rapid.SampledFrom(atespaces).Draw(rt, "atespace")
			return a.arg, a.norm, rapid.SampledFrom(ids).Draw(rt, "id")
		}
		deletes := []string{"Delete", "DeleteWithUID(uid)", "DeleteWithUID('')"}
		call := func(how, arg, norm, id string) error {
			switch how {
			case "Delete":
				return client.Delete(ctx, arg, id)
			case "DeleteWithUID(uid)":
				return client.DeleteWithUID(ctx, arg, id, uids[norm+"/"+id])
			default:
				return client.DeleteWithUID(ctx, arg, id, "")
			}
		}
		del := func(rt *rapid.T, how string) {
			arg, norm, id := draw(rt)
			key := norm + "/" + id
			if err := call(how, arg, norm, id); err != nil {
				rt.Fatalf("%s(%q, %q): %v", how, arg, id, err)
			}
			if conn, ok := pool[key]; ok {
				if st := conn.GetState(); st != connectivity.Shutdown {
					rt.Fatalf("pooled conn of %s after %s: %s, want Shutdown", key, how, st)
				}
				delete(pool, key)
				evicted = append(evicted, conn)
			}
			// Recreate the actor so that later actions find it.
			create(norm, id)
		}

		rt.Repeat(map[string]func(*rapid.T){
			"DialGuest": func(rt *rapid.T) {
				arg, norm, id := draw(rt)
				key := norm + "/" + id
				conn, err := client.DialGuest(arg, id)
				if err != nil {
					rt.Fatalf("DialGuest(%q, %q): %v", arg, id, err)
				}
				if want, ok := pool[key]; ok {
					if conn != want {
						rt.Fatalf("DialGuest(%q, %q) = %p, want pooled %p", arg, id, conn, want)
					}
					return
				}
				if seen[conn] {
					rt.Fatalf("DialGuest(%q, %q) returned a conn it returned before (%s)", arg, id, conn.GetState())
				}
				seen[conn] = true
				pool[key] = conn
			},
			"Delete":             func(rt *rapid.T) { del(rt, "Delete") },
			"DeleteWithUID(uid)": func(rt *rapid.T) { del(rt, "DeleteWithUID(uid)") },
			"DeleteWithUID('')":  func(rt *rapid.T) { del(rt, "DeleteWithUID('')") },
			"DeleteWithStaleUID": func(rt *rapid.T) {
				arg, _, id := draw(rt)
				err := client.DeleteWithUID(ctx, arg, id, "stale-uid")
				if status.Code(err) != codes.Aborted {
					rt.Fatalf("DeleteWithUID(%q, %q, stale) = %v, want Aborted", arg, id, err)
				}
			},
			"DeleteFails": func(rt *rapid.T) {
				how := rapid.SampledFrom(deletes).Draw(rt, "how")
				code := rapid.SampledFrom([]codes.Code{
					codes.Unavailable, codes.ResourceExhausted, codes.Internal,
					codes.DeadlineExceeded, codes.FailedPrecondition,
				}).Draw(rt, "code")
				arg, norm, id := draw(rt)
				control.FailDeletes(1, code)
				if err := call(how, arg, norm, id); status.Code(err) != code {
					rt.Fatalf("%s(%q, %q) with %s injected = %v, want %s", how, arg, id, code, err, code)
				}
			},
			"": func(rt *rapid.T) {
				for key, conn := range pool {
					if st := conn.GetState(); st == connectivity.Shutdown {
						rt.Fatalf("pooled conn of %s is Shutdown", key)
					}
				}
				for _, a := range atespaces {
					for _, id := range ids {
						want, ok := pool[a.norm+"/"+id]
						if !ok {
							continue
						}
						if got, err := client.DialGuest(a.arg, id); err != nil || got != want {
							rt.Fatalf("DialGuest(%q, %q) = %p, %v; want pooled %p", a.arg, id, got, err, want)
						}
					}
				}
				for _, conn := range evicted {
					if st := conn.GetState(); st != connectivity.Shutdown {
						rt.Fatalf("evicted conn is %s, want Shutdown", st)
					}
				}
			},
		})
	})
}
