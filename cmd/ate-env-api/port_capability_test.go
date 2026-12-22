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
	"bufio"
	"encoding/base64"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/internaltest/fakeoidc"
	"github.com/agent-substrate/env/internal/internaltest/testcerts"
	"github.com/agent-substrate/env/internal/portproxy"
)

// portCapKey is the key of the -port-capability-key-file of these tests.
var portCapKey = portproxy.CapabilityKey{ID: "k1", Secret: []byte(strings.Repeat("p", 32))}

// portCapKeyFile writes a key file that holds portCapKey.
func portCapKeyFile(t *testing.T) string {
	t.Helper()
	return testcerts.WriteFile(t, t.TempDir(), "keys.yaml",
		[]byte("keys:\n  - id: k1\n    secret: "+base64.StdEncoding.EncodeToString(portCapKey.Secret)+"\n"))
}

// v2Main starts main with TLS, client certificates, the OIDC provider
// "cluster", the static token, portCapKey and policy, and the port proxy
// for every atespace, in front of a WebSocket echo daemon on env1:8000.
func v2Main(t *testing.T, policy string) *mtlsMain {
	t.Helper()
	iss := fakeoidc.New(t)
	m := startMTLSMainWithPolicy(t, true, policy,
		"-oidc-config-file="+oidcConfigFile(t, iss), "-port-capability-key-file="+portCapKeyFile(t), "-port-proxy-atespaces=*")
	registerWSEchoDaemon(m.router, "env1", 8000)
	return m
}

// signedCap returns a v2 capability of portCapKey for principal on
// atespace/env1:8000, valid for an hour.
func signedCap(principal, atespace string) string {
	return portproxy.CapabilityV2(portCapKey, principal, "", atespace, "env1", 8000, time.Now().Add(time.Hour))
}

// The mtls: and oidc: principals of these tests.
var (
	v2MTLS = "mtls:" + trainerID
	v2OIDC = "oidc:cluster:" + oidcSubject
)

// wsUpgrade sends a WebSocket upgrade with capability to path without a
// client certificate and returns its status and body. A 101 connection is
// closed.
func (m *mtlsMain) wsUpgrade(t *testing.T, path, host, capability string) (int, string) {
	t.Helper()
	code, body, conn, _ := m.dialWSUpgrade(t, m.tlsWith(t), path, host, map[string]string{"Authorization": basicCapability(capability)})
	if conn != nil {
		conn.Close()
	}
	return code, strings.TrimSpace(body)
}

// TestCA63CapabilityAuthorizedAsMinter checks CA-63 through main: a v2
// capability is authorized as the principal it carries, mtls: and oidc:,
// on each use, in the path and hostname forms. An unbound atespace gets
// 403 naming that principal before any dial, also with
// -port-proxy-atespaces=*, and a capability of one principal never
// authenticates as another.
func TestCA63CapabilityAuthorizedAsMinter(t *testing.T) {
	if runAsMain() {
		return
	}
	m := v2Main(t, `bindings:
  - members: ["`+v2MTLS+`"]
    atespaces: [ate-env]
  - members: ["`+v2OIDC+`", token:static]
    atespaces: [team-b]
`)
	type form struct{ path, host string }
	forms := func(atespace string) map[string]form {
		return map[string]form{
			"path form":     {"/v1alpha/atespaces/" + atespace + "/envs/env1/ports/8000/ws", ""},
			"hostname form": {"/ws", "8000-env1." + atespace + ".ports.test"},
		}
	}
	connsBefore := m.router.AcceptedConns()
	for principal, denied := range map[string]string{v2MTLS: "team-b", v2OIDC: "ate-env"} {
		for name, f := range forms(denied) {
			code, body := m.wsUpgrade(t, f.path, f.host, signedCap(principal, denied))
			want := fmt.Sprintf("principal %q may not use atespace %q", principal, denied)
			if code != http.StatusForbidden || body != want {
				t.Errorf("%s on unbound %s (%s): got %d %q, want 403 %q", principal, denied, name, code, body, want)
			}
		}
	}
	// The principal of an mtls: capability changed to one that is bound to
	// team-b fails the MAC.
	parts := strings.Split(signedCap(v2MTLS, "team-b"), ".")
	parts[3] = base64.RawURLEncoding.EncodeToString([]byte(v2OIDC))
	if code, body := m.wsUpgrade(t, "/v1alpha/atespaces/team-b/envs/env1/ports/8000/ws", "", strings.Join(parts, ".")); code != http.StatusUnauthorized {
		t.Errorf("mtls: capability relabeled as oidc: got %d %q, want 401", code, body)
	}
	if n := m.router.AcceptedConns() - connsBefore; n != 0 {
		t.Errorf("refused capabilities dialed the router %d times, want 0", n)
	}
	for principal, allowed := range map[string]string{v2MTLS: "ate-env", v2OIDC: "team-b"} {
		for name, f := range forms(allowed) {
			if code, body := m.wsUpgrade(t, f.path, f.host, signedCap(principal, allowed)); code != http.StatusSwitchingProtocols {
				t.Errorf("%s on bound %s (%s): got %d %q, want 101", principal, allowed, name, code, body)
			}
		}
	}
}

// v2BindingPolicy binds the mtls: and oidc: principals to ate-env.
var v2BindingPolicy = `bindings:
  - members: ["` + v2MTLS + `", "` + v2OIDC + `"]
    atespaces: [ate-env]
`

// TestCA63BindingRemovalDeniesNextUse checks CA-63 through main: after a
// change to the policy removes the binding of a v2 capability's principal,
// its next upgrade gets 403 with the principal and the atespace, before any
// dial.
func TestCA63BindingRemovalDeniesNextUse(t *testing.T) {
	if runAsMain() {
		return
	}
	m := v2Main(t, v2BindingPolicy)
	const path = "/v1alpha/envs/env1/ports/8000/ws"
	for _, principal := range []string{v2MTLS, v2OIDC} {
		if code, body := m.wsUpgrade(t, path, "", signedCap(principal, "ate-env")); code != http.StatusSwitchingProtocols {
			t.Fatalf("%s before the change: got %d %q, want 101", principal, code, body)
		}
	}
	replaceFile(t, m.policyFile, []byte("bindings: [{members: [anonymous], atespaces: [team-z]}]\n"))
	connsBefore := m.router.AcceptedConns()
	for _, principal := range []string{v2MTLS, v2OIDC} {
		code, body := m.wsUpgrade(t, path, "", signedCap(principal, "ate-env"))
		want := fmt.Sprintf("principal %q may not use atespace %q", principal, "ate-env")
		if code != http.StatusForbidden || body != want {
			t.Errorf("%s after the change: got %d %q, want 403 %q", principal, code, body, want)
		}
	}
	if n := m.router.AcceptedConns() - connsBefore; n != 0 {
		t.Errorf("denied capabilities dialed the router %d times, want 0", n)
	}
}

// TestCA63OpenWebSocketOutlivesBindingRemoval checks CA-63 and decision
// CA-W through main: a WebSocket that a v2 capability opened stays open
// after a change to the policy removes its principal's binding.
func TestCA63OpenWebSocketOutlivesBindingRemoval(t *testing.T) {
	if runAsMain() {
		return
	}
	m := v2Main(t, v2BindingPolicy)
	const path = "/v1alpha/envs/env1/ports/8000/ws"
	type ws struct {
		conn net.Conn
		br   *bufio.Reader
	}
	open := map[string]ws{}
	for _, principal := range []string{v2MTLS, v2OIDC} {
		code, body, conn, br := m.dialWSUpgrade(t, m.tlsWith(t), path, "", map[string]string{"Authorization": basicCapability(signedCap(principal, "ate-env"))})
		if code != http.StatusSwitchingProtocols {
			t.Fatalf("%s: got %d %q, want 101", principal, code, body)
		}
		defer conn.Close()
		open[principal] = ws{conn, br}
	}
	exchange := func(label string, w ws, msg string) {
		t.Helper()
		if _, err := io.WriteString(w.conn, msg+"\n"); err != nil {
			t.Fatalf("%s write: %v", label, err)
		}
		if got, err := w.br.ReadString('\n'); err != nil || got != "re:"+msg+"\n" {
			t.Fatalf("%s read = %q, %v; want %q", label, got, err, "re:"+msg+"\n")
		}
	}
	for principal, w := range open {
		exchange(principal+" before the change", w, "before")
	}
	replaceFile(t, m.policyFile, []byte("bindings: [{members: [anonymous], atespaces: [team-z]}]\n"))
	for principal := range open {
		if code, _ := m.wsUpgrade(t, path, "", signedCap(principal, "ate-env")); code != http.StatusForbidden {
			t.Errorf("%s: next upgrade after the change got %d, want 403", principal, code)
		}
	}
	for principal, w := range open {
		exchange(principal+" after the change", w, "after")
	}
}

// TestCA64V2CertAndCapabilityRefused checks CA-64 and CA-14 through main: a
// v2 capability next to a client certificate gets 401 and reaches no
// daemon. Without the certificate it passes.
func TestCA64V2CertAndCapabilityRefused(t *testing.T) {
	if runAsMain() {
		return
	}
	m := v2Main(t, v2BindingPolicy)
	const path = "/v1alpha/envs/env1/ports/8000/ws"
	capability := basicCapability(signedCap(v2MTLS, "ate-env"))
	cert := m.tlsWith(t, m.clientCA.ClientBundle(t, trainerID))
	code, _, conn, _ := m.dialWSUpgrade(t, cert, path, "", map[string]string{"Authorization": capability})
	if conn != nil {
		conn.Close()
	}
	if code != http.StatusUnauthorized {
		t.Errorf("certificate and v2 capability: got %d, want 401", code)
	}
	if n := m.router.AcceptedConns(); n != 0 {
		t.Errorf("refused request dialed the router %d times, want 0", n)
	}
	if code, body := m.wsUpgrade(t, path, "", signedCap(v2MTLS, "ate-env")); code != http.StatusSwitchingProtocols {
		t.Errorf("v2 capability without a certificate: got %d %q, want 101", code, body)
	}
}

// TestCA65MainRefusesBadKeyFile checks CA-65 through main: a key file that
// is missing or not valid, or the flag without an authenticator, ends the
// process before it serves, with an error that names the flag.
func TestCA65MainRefusesBadKeyFile(t *testing.T) {
	if runAsMain() {
		return
	}
	dir := t.TempDir()
	token := "-auth-token-file=" + testcerts.WriteFile(t, dir, "token", []byte(staticToken+"\n"))
	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"missing file":           {[]string{"-listen=127.0.0.1:0", token, "-port-capability-key-file=" + dir + "/missing.yaml"}, "-port-capability-key-file"},
		"zero-byte file":         {[]string{"-listen=127.0.0.1:0", token, "-port-capability-key-file=" + testcerts.WriteFile(t, dir, "empty.yaml", nil)}, "the file is empty"},
		"short secret":           {[]string{"-listen=127.0.0.1:0", token, "-port-capability-key-file=" + testcerts.WriteFile(t, dir, "short.yaml", []byte("keys: [{id: k1, secret: c2hvcnQ=}]\n"))}, "shorter than 32 bytes"},
		"no authenticator":       {[]string{"-listen=127.0.0.1:0", "-port-capability-key-file=" + portCapKeyFile(t)}, "-port-capability-key-file needs"},
		"insecure-no-auth alone": {[]string{"-listen=0.0.0.0:0", "-insecure-plaintext", "-insecure-no-auth", "-port-capability-key-file=" + portCapKeyFile(t)}, "-port-capability-key-file needs"},
	} {
		if out := exitMain(t, tc.args...); !strings.Contains(out, tc.want) {
			t.Errorf("%s: output lacks %q:\n%s", name, tc.want, out)
		}
	}
}

// TestCA65EmptyKeyListStarts checks CA-65 through main: a key file with an
// explicit empty list starts and logs a warning that names the file.
// TestCA67EmptyKeyListRevokesAll checks that it refuses every v2 capability.
func TestCA65EmptyKeyListStarts(t *testing.T) {
	if runAsMain() {
		return
	}
	dir := t.TempDir()
	keys := testcerts.WriteFile(t, dir, "keys.yaml", []byte("keys: []\n"))
	p := startMain(t, "-listen=127.0.0.1:0", "-ateapi="+startControl(t),
		"-auth-token-file="+testcerts.WriteFile(t, dir, "token", []byte(staticToken+"\n")), "-port-capability-key-file="+keys)
	if out := p.logs(); !strings.Contains(out, keys) || !strings.Contains(out, "holds no key") {
		t.Errorf("the log lacks a warning that names %s:\n%s", keys, out)
	}
}

// TestCA63PolicyBeforeAtespacesFlag checks CA-63 through main: the policy
// check of a v2 capability's principal runs before --port-proxy-atespaces,
// so an unbound principal on an atespace outside that flag gets the 403 of
// the policy, which names the principal, and nothing is dialed.
func TestCA63PolicyBeforeAtespacesFlag(t *testing.T) {
	if runAsMain() {
		return
	}
	m := startMTLSMainWithPolicy(t, true, v2BindingPolicy,
		"-oidc-config-file="+oidcConfigFile(t, fakeoidc.New(t)), "-port-capability-key-file="+portCapKeyFile(t))
	registerWSEchoDaemon(m.router, "env1", 8000)
	for _, principal := range []string{v2MTLS, v2OIDC} {
		code, body := m.wsUpgrade(t, "/v1alpha/atespaces/team-b/envs/env1/ports/8000/ws", "", signedCap(principal, "team-b"))
		want := fmt.Sprintf("principal %q may not use atespace %q", principal, "team-b")
		if code != http.StatusForbidden || body != want {
			t.Errorf("%s on team-b outside -port-proxy-atespaces: got %d %q, want 403 %q", principal, code, body, want)
		}
	}
	if n := m.router.AcceptedConns(); n != 0 {
		t.Errorf("denied capabilities dialed the router %d times, want 0", n)
	}
}

// TestCA71NamedTokenCapabilityThroughMain checks CA-71 and CA-78 through
// main: a token:<name> v2 capability bound to that name's token of
// -auth-tokens-file opens a WebSocket, and after the tokens file gives the
// name another token, the same capability gets 401.
func TestCA71NamedTokenCapabilityThroughMain(t *testing.T) {
	if runAsMain() {
		return
	}
	tokens := writeNamedTokens(t)
	m := startAuthMainWithPolicy(t, namedTokensPolicy, "-auth-tokens-file="+tokens, "-port-capability-key-file="+portCapKeyFile(t))
	registerWSEchoDaemon(m.router, "env1", 8000)
	const path = "/v1alpha/envs/env1/ports/8000/ws"
	capability := portproxy.CapabilityV2(portCapKey, "token:alice", portproxy.TokenBinding(aliceToken), "ate-env", "env1", 8000, time.Now().Add(time.Hour))
	if code, body := m.wsUpgrade(t, path, "", capability); code != http.StatusSwitchingProtocols {
		t.Fatalf("token:alice capability: got %d %q, want 101", code, body)
	}
	replaceFile(t, tokens, []byte("alice: alice-new-token-0123456789\nbob: "+bobToken+"\n"))
	if code, body := m.wsUpgrade(t, path, "", capability); code != http.StatusUnauthorized {
		t.Errorf("token:alice capability after the rotation: got %d %q, want 401", code, body)
	}
}
