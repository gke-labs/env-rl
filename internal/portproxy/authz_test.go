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

package portproxy_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/portproxy"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
)

func newTestAuthorizer(t *testing.T, policy string) *apiservice.Authorizer {
	t.Helper()
	path := filepath.Join(t.TempDir(), "policy.yaml")
	if err := os.WriteFile(path, []byte(policy), 0o600); err != nil {
		t.Fatal(err)
	}
	a, err := apiservice.NewAuthorizer(path, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// formRequests builds requests to port 8000 of env1 in atespace across the
// header, path and hostname forms. Empty atespace uses the default shape of
// each form (which resolves to ate-env).
func formRequests(t *testing.T, base, atespace string, extraHeaders map[string]string) map[string]*http.Request {
	t.Helper()
	pathURL := base + "/v1alpha/envs/env1/ports/8000/hello"
	host := "8000-env1.ports.test"
	if atespace != "" {
		pathURL = base + "/v1alpha/atespaces/" + atespace + "/envs/env1/ports/8000/hello"
		host = "8000-env1." + atespace + ".ports.test"
	}
	mk := func(url, hostHdr string, headers map[string]string) *http.Request {
		req, err := http.NewRequest(http.MethodGet, url, nil)
		if err != nil {
			t.Fatal(err)
		}
		if hostHdr != "" {
			req.Host = hostHdr
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		for k, v := range extraHeaders {
			req.Header.Set(k, v)
		}
		return req
	}
	hdr := map[string]string{portproxy.EnvIDHeader: "env1", portproxy.EnvPortHeader: "8000"}
	if atespace != "" {
		hdr[portproxy.EnvAtespaceHeader] = atespace
	}
	return map[string]*http.Request{
		"header form":   mk(base+"/hello", "", hdr),
		"path form":     mk(pathURL, "", nil),
		"hostname form": mk(base+"/hello", host, nil),
	}
}

// TestCA10PortProxyDeniedNoWake checks CA-10: a port-proxy request whose
// principal is not bound to the target's atespace gets 403 in the header,
// path and hostname forms before any wake, state read or router dial, both
// with an authenticator and with anonymous when no authenticator is set.
func TestCA10PortProxyDeniedNoWake(t *testing.T) {
	const teamAPrincipal = "mtls:spiffe://cluster.local/ns/team-a/sa/trainer"
	authz := newTestAuthorizer(t, `bindings:
  - members: ["`+teamAPrincipal+`", anonymous]
    atespaces: [team-a]
`)

	t.Run("authenticated principal", func(t *testing.T) {
		s := newSetup(t)
		var wakeCalls, stateCalls, daemonCalls atomic.Int32
		s.router.RegisterPort("env1", 8000, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			daemonCalls.Add(1)
			io.WriteString(w, "daemon")
		}))
		srv := dispatchProxy(t, s, portproxy.Options{
			PortHostSuffix: "ports.test",
			WakeWaitCap:    time.Minute,
			Wake: func(context.Context, string, string) error {
				wakeCalls.Add(1)
				return nil
			},
			ActorState: func(context.Context, string, string) (ateapipb.ActorState, error) {
				stateCalls.Add(1)
				return ateapipb.ActorState_ACTOR_STATE_RUNNING, nil
			},
			Authenticate: func(_ *http.Request, credential string) (string, error) {
				if credential == "Bearer ok" {
					return teamAPrincipal, nil
				}
				return "", errors.New("unauthorized")
			},
			Authorize: authz.AuthorizePortProxy,
		})

		connectsBefore := s.router.connectCount()
		for _, target := range []struct {
			atespace string
			want     string
		}{
			{"", "ate-env"},
			{"team-b", "team-b"},
		} {
			for form, req := range formRequests(t, srv.URL, target.atespace, map[string]string{
				portproxy.EnvAuthorizationHeader: "Bearer ok",
				portproxy.EnvWakeWaitHeader:      "30",
			}) {
				ans := send(t, req)
				wantBody := fmt.Sprintf("principal %q may not use atespace %q\n", teamAPrincipal, target.want)
				if ans.status != http.StatusForbidden || ans.body != wantBody {
					t.Errorf("%s (%s): got %d %q, want 403 %q", form, target.want, ans.status, ans.body, wantBody)
				}
			}
		}
		if wakeCalls.Load() != 0 || stateCalls.Load() != 0 || s.router.connectCount() != connectsBefore || daemonCalls.Load() != 0 {
			t.Errorf("denied requests triggered side effects: wake=%d state=%d connects=%d daemon=%d; want all 0",
				wakeCalls.Load(), stateCalls.Load(), s.router.connectCount()-connectsBefore, daemonCalls.Load())
		}

		// Positive control: a bound atespace wakes and reaches the daemon.
		for form, req := range formRequests(t, srv.URL, "team-a", map[string]string{
			portproxy.EnvAuthorizationHeader: "Bearer ok",
			portproxy.EnvWakeWaitHeader:      "5",
		}) {
			if ans := send(t, req); ans.status != http.StatusOK || ans.body != "daemon" {
				t.Errorf("%s (team-a): got %d %q, want 200 daemon", form, ans.status, ans.body)
			}
		}
		if wakeCalls.Load() != 3 || daemonCalls.Load() != 3 {
			t.Errorf("allowed requests: wake=%d daemon=%d, want 3 and 3", wakeCalls.Load(), daemonCalls.Load())
		}
	})

	t.Run("anonymous without Authenticate", func(t *testing.T) {
		s := newSetup(t)
		var wakeCalls, stateCalls atomic.Int32
		var mu sync.Mutex
		var seenAuth []string
		s.router.RegisterPort("env1", 8000, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			seenAuth = append(seenAuth, r.Header.Get("Authorization"))
			mu.Unlock()
			io.WriteString(w, "daemon")
		}))
		srv := dispatchProxy(t, s, portproxy.Options{
			PortHostSuffix: "ports.test",
			WakeWaitCap:    time.Minute,
			Wake: func(context.Context, string, string) error {
				wakeCalls.Add(1)
				return nil
			},
			ActorState: func(context.Context, string, string) (ateapipb.ActorState, error) {
				stateCalls.Add(1)
				return ateapipb.ActorState_ACTOR_STATE_RUNNING, nil
			},
			Authorize: authz.AuthorizePortProxy,
		})

		connectsBefore := s.router.connectCount()
		for _, target := range []struct {
			atespace string
			want     string
		}{
			{"", "ate-env"},
			{"team-b", "team-b"},
		} {
			for form, req := range formRequests(t, srv.URL, target.atespace, map[string]string{
				"Authorization":             "Bearer daemon-secret",
				portproxy.EnvWakeWaitHeader: "30",
			}) {
				ans := send(t, req)
				wantBody := fmt.Sprintf("principal %q may not use atespace %q\n", apiservice.PrincipalAnonymous, target.want)
				if ans.status != http.StatusForbidden || ans.body != wantBody {
					t.Errorf("%s (%s): got %d %q, want 403 %q", form, target.want, ans.status, ans.body, wantBody)
				}
			}
		}
		if wakeCalls.Load() != 0 || stateCalls.Load() != 0 || s.router.connectCount() != connectsBefore {
			t.Errorf("denied anonymous requests triggered side effects: wake=%d state=%d connects=%d; want all 0",
				wakeCalls.Load(), stateCalls.Load(), s.router.connectCount()-connectsBefore)
		}

		// Allowed anonymous request keeps the daemon's Authorization header untouched.
		for form, req := range formRequests(t, srv.URL, "team-a", map[string]string{
			"Authorization": "Bearer daemon-secret",
		}) {
			if ans := send(t, req); ans.status != http.StatusOK || ans.body != "daemon" {
				t.Errorf("%s (team-a): got %d %q, want 200 daemon", form, ans.status, ans.body)
			}
		}
		mu.Lock()
		gotAuth := append([]string(nil), seenAuth...)
		mu.Unlock()
		if len(gotAuth) != 3 {
			t.Fatalf("daemon saw %d requests, want 3", len(gotAuth))
		}
		for _, a := range gotAuth {
			if a != "Bearer daemon-secret" {
				t.Errorf("daemon saw Authorization %q, want %q", a, "Bearer daemon-secret")
			}
		}
	})
}

// TestCA10PolicyBeforeAtespacesFlag checks CA-10: the policy check runs
// after the caller check and before --port-proxy-atespaces, so the 403 of
// an unbound principal does not depend on that flag, while the flag stays a
// server-wide ceiling for a bound principal.
func TestCA10PolicyBeforeAtespacesFlag(t *testing.T) {
	const teamAPrincipal = "mtls:spiffe://cluster.local/ns/team-a/sa/trainer"
	authz := newTestAuthorizer(t, `bindings:
  - members: ["`+teamAPrincipal+`"]
    atespaces: [ate-env]
  - members: [token:static]
    atespaces: [ate-env, team-b]
`)
	authenticate := func(_ *http.Request, credential string) (string, error) {
		switch credential {
		case "Bearer static":
			return apiservice.PrincipalStaticToken, nil
		case "Bearer team-a":
			return teamAPrincipal, nil
		default:
			return "", errors.New("unauthorized")
		}
	}

	start := func(atespaces []string) (*setup, string, *atomic.Int32) {
		t.Helper()
		s := newSetup(t)
		var wakeCalls atomic.Int32
		s.router.RegisterPort("env1", 8000, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			io.WriteString(w, "daemon")
		}))
		srv := dispatchProxy(t, s, portproxy.Options{
			PortHostSuffix: "ports.test",
			Atespaces:      atespaces,
			WakeWaitCap:    time.Minute,
			Wake: func(context.Context, string, string) error {
				wakeCalls.Add(1)
				return nil
			},
			Authenticate: authenticate,
			Authorize:    authz.AuthorizePortProxy,
		})
		return s, srv.URL, &wakeCalls
	}

	sNarrow, narrowURL, wakeNarrow := start([]string{"ate-env"})
	sWild, wildURL, wakeWild := start(nil)

	// Unbound principal targeting team-b gets the exact same policy 403
	// whether --port-proxy-atespaces excludes team-b or allows *.
	wantPolicyBody := fmt.Sprintf("principal %q may not use atespace %q\n", teamAPrincipal, "team-b")
	for form, narrowReq := range formRequests(t, narrowURL, "team-b", map[string]string{
		portproxy.EnvAuthorizationHeader: "Bearer team-a",
		portproxy.EnvWakeWaitHeader:      "10",
	}) {
		wildReq := formRequests(t, wildURL, "team-b", map[string]string{
			portproxy.EnvAuthorizationHeader: "Bearer team-a",
			portproxy.EnvWakeWaitHeader:      "10",
		})[form]
		gotNarrow := send(t, narrowReq)
		gotWild := send(t, wildReq)
		if gotNarrow.status != http.StatusForbidden || gotNarrow.body != wantPolicyBody {
			t.Errorf("narrow %s: got %d %q, want 403 %q", form, gotNarrow.status, gotNarrow.body, wantPolicyBody)
		}
		if gotNarrow.status != gotWild.status || gotNarrow.body != gotWild.body {
			t.Errorf("%s: narrow=%d %q vs wild=%d %q; 403 of unbound principal must not depend on Atespaces",
				form, gotNarrow.status, gotNarrow.body, gotWild.status, gotWild.body)
		}
		if strings.Contains(gotNarrow.body, "does not forward") {
			t.Errorf("%s: body %q leaked --port-proxy-atespaces message", form, gotNarrow.body)
		}
	}

	// Unauthenticated caller targeting team-b gets 401 before the policy check
	// and before --port-proxy-atespaces.
	for form, req := range formRequests(t, narrowURL, "team-b", map[string]string{
		portproxy.EnvAuthorizationHeader: "Bearer wrong",
	}) {
		if ans := send(t, req); ans.status != http.StatusUnauthorized {
			t.Errorf("unauthenticated %s: got %d, want 401 before policy", form, ans.status)
		}
	}
	if wakeNarrow.Load() != 0 || wakeWild.Load() != 0 || sNarrow.router.connectCount() != 0 || sWild.router.connectCount() != 0 {
		t.Errorf("refused calls woke or dialed: wakeNarrow=%d wakeWild=%d connNarrow=%d connWild=%d",
			wakeNarrow.Load(), wakeWild.Load(), sNarrow.router.connectCount(), sWild.router.connectCount())
	}

	// Bound principal (token:static) still hits --port-proxy-atespaces on the
	// narrow proxy and succeeds on the wildcard proxy.
	wantFlagBody := fmt.Sprintf("the port proxy does not forward to atespace %q\n", "team-b")
	for form, req := range formRequests(t, narrowURL, "team-b", map[string]string{
		portproxy.EnvAuthorizationHeader: "Bearer static",
	}) {
		if ans := send(t, req); ans.status != http.StatusForbidden || ans.body != wantFlagBody {
			t.Errorf("bound principal on narrow %s: got %d %q, want 403 %q", form, ans.status, ans.body, wantFlagBody)
		}
	}
	for form, req := range formRequests(t, wildURL, "team-b", map[string]string{
		portproxy.EnvAuthorizationHeader: "Bearer static",
	}) {
		if ans := send(t, req); ans.status != http.StatusOK || ans.body != "daemon" {
			t.Errorf("bound principal on wild %s: got %d %q, want 200 daemon", form, ans.status, ans.body)
		}
	}
}
