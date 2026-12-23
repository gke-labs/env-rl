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

package apiservice_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/portproxy"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	aliceToken = "alice-token-0123456789"
	bobToken   = "bob-token-0123456789ab"
)

// logRecorder collects the lines of a logf.
type logRecorder struct {
	mu    sync.Mutex
	lines []string
}

func (l *logRecorder) logf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

func (l *logRecorder) all() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.lines, "\n")
}

// writeTokens writes data to path with a modification time one second after
// the file's last one, so each write is a change on any filesystem.
func writeTokens(t *testing.T, path, data string) {
	t.Helper()
	next := time.Now()
	if fi, err := os.Stat(path); err == nil {
		next = fi.ModTime().Add(time.Second)
	}
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, next, next); err != nil {
		t.Fatal(err)
	}
}

// principalOf authenticates "Bearer <token>" with auth.
func principalOf(auth *apiservice.Authenticator, token string) (string, error) {
	return auth.Authenticate(context.Background(), nil, []string{"Bearer " + token})
}

// TestCA44NamedTokensFileValidation checks CA-44: the line format, the name
// and token checks, repeats, and errors that name the line and no token.
func TestCA44NamedTokensFileValidation(t *testing.T) {
	dir := t.TempDir()
	valid := "# callers\n\nalice: " + aliceToken + "\n  bob :" + bobToken + "  \nc: " + strings.Repeat("A", 16) + "==\n"
	path := filepath.Join(dir, "ok")
	writeTokens(t, path, valid)
	named, err := apiservice.NewNamedTokensFromFile(path, t.Logf)
	if err != nil {
		t.Fatalf("valid file: %v", err)
	}
	auth := apiservice.NewAuthenticator(nil, named, false, nil, nil)
	for token, want := range map[string]string{aliceToken: "token:alice", bobToken: "token:bob", strings.Repeat("A", 16) + "==": "token:c"} {
		if got, err := principalOf(auth, token); err != nil || got != want {
			t.Errorf("principal of a token of %s = %q, %v", want, got, err)
		}
	}

	const secret = "S3cretS3cretS3cret"
	for name, tc := range map[string]struct{ data, want string }{
		"no colon":           {"alice " + secret + "\n", "line 1"},
		"bare token":         {"# x\n" + secret + "\n", "line 2"},
		"token first":        {secret + ": alice\n", "line 1"},
		"hex token first":    {"0123456789abcdef0123: alice\n", "line 1"},
		"hex token twice":    {"0123456789abcdef0123: aliceAliceAliceAlice\n0123456789abcdef0123: bobBobBobBobBobBob\n", "line 2"},
		"empty name":         {": " + secret + "\n", "line 1"},
		"upper-case name":    {"Alice: " + secret + "\n", "line 1"},
		"dotted name":        {"a.b: " + secret + "\n", "line 1"},
		"name static":        {"static: " + secret + "\n", "line 1"},
		"empty token":        {"alice:\n", "line 1"},
		"short token":        {"alice: " + secret[:15] + "\n", "line 1"},
		"padded short token": {"alice: a" + strings.Repeat("=", 15) + "\n", "line 1"},
		"15 chars plus =":    {"alice: " + strings.Repeat("A", 15) + "=\n", "line 1"},
		"space in token":     {"alice: S3cret S3cretS3cret\n", "line 1"},
		"colon in token":     {"alice: S3cret:S3cretS3cret\n", "line 1"},
		"inner =":            {"alice: S3cret=S3cretS3cret\n", "line 1"},
		"only =":             {"alice: " + strings.Repeat("=", 16) + "\n", "line 1"},
		"repeated name":      {"alice: " + secret + "\nalice: " + secret + "x\n", "line 2"},
		"shared token":       {"alice: " + secret + "\n\nbob: " + secret + "\n", "line 3"},
		"comments only":      {"# alice: " + secret + "\n\n", "no token"},
		"empty file":         {"", "no token"},
		"non-ASCII token":    {"alice: S3cretS3cretS3cr\u00e9t\n", "line 1"},
		"tab in the token":   {"alice: S3cretS3c\tretS3cret\n", "line 1"},
	} {
		p := filepath.Join(dir, strings.ReplaceAll(name, " ", "-"))
		writeTokens(t, p, tc.data)
		_, err := apiservice.NewNamedTokensFromFile(p, t.Logf)
		switch {
		case err == nil:
			t.Errorf("%s: NewNamedTokensFromFile = nil error", name)
		case !strings.Contains(err.Error(), tc.want):
			t.Errorf("%s: error %q lacks %q", name, err, tc.want)
		case strings.Contains(err.Error(), "S3cret") || strings.Contains(err.Error(), "0123456789abcdef"):
			t.Errorf("%s: error %q names the token", name, err)
		}
	}
	if _, err := apiservice.NewNamedTokensFromFile(filepath.Join(dir, "missing"), t.Logf); err == nil {
		t.Error("a missing file: nil error")
	}
	if _, err := apiservice.NewNamedTokensFromFile("", t.Logf); err == nil {
		t.Error("an empty path: nil error")
	}
}

// TestCA45NamedTokenWithStaticToken checks CA-45 in the Authenticator: the
// static token stays token:static and is compared first, also when a named
// token has its value, named tokens give token:<name>, and an unknown token
// or a wrong scheme gets the message of a wrong static token.
func TestCA45NamedTokenWithStaticToken(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tokens")
	writeTokens(t, path, "alice: "+aliceToken+"\nbob: "+bobToken+"\ncarol: static-token-value\n")
	named, err := apiservice.NewNamedTokensFromFile(path, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	static, err := apiservice.NewBearerAuth("static-token-value")
	if err != nil {
		t.Fatal(err)
	}
	staticOnly := apiservice.NewAuthenticator(static, nil, false, nil, nil)
	_, wrongStatic := principalOf(staticOnly, "nope")
	for name, auth := range map[string]*apiservice.Authenticator{
		"named only":       apiservice.NewAuthenticator(nil, named, false, nil, nil),
		"static and named": apiservice.NewAuthenticator(static, named, false, nil, nil),
	} {
		if !auth.Enabled() {
			t.Errorf("%s: Enabled = false", name)
		}
		for token, want := range map[string]string{aliceToken: "token:alice", bobToken: "token:bob"} {
			if got, err := principalOf(auth, token); err != nil || got != want {
				t.Errorf("%s: principal = %q, %v; want %q", name, got, err, want)
			}
		}
		for _, cred := range [][]string{{"Bearer nope"}, {"Basic " + aliceToken}, {aliceToken}, nil} {
			_, err := auth.Authenticate(context.Background(), nil, cred)
			if status.Code(err) != codes.Unauthenticated || status.Convert(err).Message() != status.Convert(wrongStatic).Message() {
				t.Errorf("%s: %q: %v, want %v", name, cred, err, wrongStatic)
			}
		}
	}
	both := apiservice.NewAuthenticator(static, named, false, nil, nil)
	if got, err := principalOf(both, "static-token-value"); err != nil || got != apiservice.PrincipalStaticToken {
		t.Errorf("static token = %q, %v; want token:static", got, err)
	}
}

// TestCA46NamedTokensReload checks CA-46: a changed file takes effect at the
// next authentication, a removed token is refused and a new one passes.
func TestCA46NamedTokensReload(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tokens")
	writeTokens(t, path, "alice: "+aliceToken+"\n")
	logs := &logRecorder{}
	named, err := apiservice.NewNamedTokensFromFile(path, logs.logf)
	if err != nil {
		t.Fatal(err)
	}
	auth := apiservice.NewAuthenticator(nil, named, false, nil, nil)
	if got, err := principalOf(auth, aliceToken); err != nil || got != "token:alice" {
		t.Fatalf("alice before the change = %q, %v", got, err)
	}
	writeTokens(t, path, "bob: "+bobToken+"\n")
	if _, err := principalOf(auth, aliceToken); status.Code(err) != codes.Unauthenticated {
		t.Errorf("a removed token: %v, want Unauthenticated", err)
	}
	if got, err := principalOf(auth, bobToken); err != nil || got != "token:bob" {
		t.Errorf("a new token = %q, %v; want token:bob", got, err)
	}
	// A Secret update swaps the file: another file in its place is a change.
	tmp := path + ".new"
	if err := os.WriteFile(tmp, []byte("alice: "+aliceToken+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
	if got, err := principalOf(auth, aliceToken); err != nil || got != "token:alice" {
		t.Errorf("after a swap = %q, %v; want token:alice", got, err)
	}
	// A changed file with no token revokes the last one.
	writeTokens(t, path, "# no callers\n")
	if _, err := principalOf(auth, aliceToken); status.Code(err) != codes.Unauthenticated {
		t.Errorf("after emptying the file: %v, want Unauthenticated", err)
	}
	if out := logs.all(); strings.Contains(out, aliceToken) || strings.Contains(out, bobToken) {
		t.Errorf("the log names a token:\n%s", out)
	}
}

// TestCA46BadReloadKeepsLastGood checks CA-46: a change that fails the
// checks of CA-44, a missing file and an unreadable file keep the last good
// tokens and log why, without a token; a later good change is read.
func TestCA46BadReloadKeepsLastGood(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tokens")
	writeTokens(t, path, "alice: "+aliceToken+"\n")
	logs := &logRecorder{}
	named, err := apiservice.NewNamedTokensFromFile(path, logs.logf)
	if err != nil {
		t.Fatal(err)
	}
	auth := apiservice.NewAuthenticator(nil, named, false, nil, nil)
	keeps := func(what string) {
		t.Helper()
		if got, err := principalOf(auth, aliceToken); err != nil || got != "token:alice" {
			t.Errorf("%s: alice = %q, %v; want the last good token:alice", what, got, err)
		}
	}
	writeTokens(t, path, "bob: "+bobToken+"\nbob: "+aliceToken+"\n")
	keeps("a repeated name")
	if _, err := principalOf(auth, bobToken); err == nil {
		t.Error("a token of a refused file passed")
	}
	if !strings.Contains(logs.all(), "line 2") {
		t.Errorf("the log lacks the refused line:\n%s", logs.all())
	}
	// A refused file is parsed once: valid content written in place with the
	// same size and modification time has the stat of the refused file, so
	// it does not load.
	refused, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("bob: "+bobToken+"\ncat: "+aliceToken+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, refused.ModTime(), refused.ModTime()); err != nil {
		t.Fatal(err)
	}
	keeps("a refused file with the same stat")
	if _, err := principalOf(auth, bobToken); status.Code(err) != codes.Unauthenticated {
		t.Errorf("a refused file with the same stat was read again: bob = %v, want Unauthenticated", err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	keeps("a missing file")
	keeps("a missing file, again")
	if n := strings.Count(logs.all(), "no such file"); n != 1 {
		t.Errorf("a missing file was logged %d times, want once:\n%s", n, logs.all())
	}
	writeTokens(t, path, "bob: "+bobToken+"\n")
	if got, err := principalOf(auth, bobToken); err != nil || got != "token:bob" {
		t.Errorf("a good change after a bad one = %q, %v; want token:bob", got, err)
	}
	// The loaded file coming back clears the logged error: a file that goes
	// missing a second time is logged a second time.
	kept := path + ".kept"
	if err := os.Link(path, kept); err != nil {
		t.Fatal(err)
	}
	before := strings.Count(logs.all(), "no such file")
	for range 2 {
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		if got, err := principalOf(auth, bobToken); err != nil || got != "token:bob" {
			t.Errorf("a missing file: bob = %q, %v; want token:bob", got, err)
		}
		if err := os.Link(kept, path); err != nil {
			t.Fatal(err)
		}
		if got, err := principalOf(auth, bobToken); err != nil || got != "token:bob" {
			t.Errorf("the same file put back: bob = %q, %v; want token:bob", got, err)
		}
	}
	if n := strings.Count(logs.all(), "no such file") - before; n != 2 {
		t.Errorf("a file that went missing two times was logged %d times, want 2:\n%s", n, logs.all())
	}
	// A read that fails (mode 0) logs once, keeps the last tokens, and
	// recovers when the file becomes readable with the same stat.
	if os.Geteuid() != 0 {
		writeTokens(t, path, "alice: "+aliceToken+"\n")
		if err := os.Chmod(path, 0); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(path, 0o600) })
		for range 2 {
			if got, err := principalOf(auth, bobToken); err != nil || got != "token:bob" {
				t.Errorf("unreadable file: bob = %q, %v; want token:bob", got, err)
			}
			if _, err := principalOf(auth, aliceToken); status.Code(err) != codes.Unauthenticated {
				t.Errorf("unreadable file: alice = %v, want Unauthenticated", err)
			}
		}
		if n := strings.Count(logs.all(), "permission denied"); n != 1 {
			t.Errorf("an unreadable file was logged %d times, want once:\n%s", n, logs.all())
		}
		if err := os.Chmod(path, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := principalOf(auth, bobToken); status.Code(err) != codes.Unauthenticated {
			t.Errorf("after chmod 0600 with the same stat: bob = %v, want Unauthenticated", err)
		}
		if got, err := principalOf(auth, aliceToken); err != nil || got != "token:alice" {
			t.Errorf("after chmod 0600 with the same stat: alice = %q, %v; want token:alice", got, err)
		}
	}
	if out := logs.all(); strings.Contains(out, aliceToken) || strings.Contains(out, bobToken) {
		t.Errorf("the log names a token:\n%s", out)
	}
}

// TestCA49CapabilityNotKeyedWithNamedToken checks CA-49: a port capability
// keyed with the static token authenticates as token:static next to named
// tokens, and one keyed with a named token is refused, with or without a
// static token. A named token in a forwarded Authorization is refused.
func TestCA49CapabilityNotKeyedWithNamedToken(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tokens")
	writeTokens(t, path, "alice: "+aliceToken+"\n")
	named, err := apiservice.NewNamedTokensFromFile(path, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	static, err := apiservice.NewBearerAuth("static-token-value")
	if err != nil {
		t.Fatal(err)
	}
	exp := time.Now().Add(time.Minute)
	both := apiservice.NewAuthenticator(static, named, false, nil, nil)
	if got, err := both.CheckCapability(portproxy.Capability("static-token-value", "ate-env", "env1", 8000, exp), "ate-env", "env1", 8000); err != nil || got != apiservice.PrincipalStaticToken {
		t.Errorf("a capability keyed with the static token = %q, %v; want token:static", got, err)
	}
	for name, auth := range map[string]*apiservice.Authenticator{
		"static and named": both,
		"named only":       apiservice.NewAuthenticator(nil, named, false, nil, nil),
	} {
		if _, err := auth.CheckCapability(portproxy.Capability(aliceToken, "ate-env", "env1", 8000, exp), "ate-env", "env1", 8000); status.Code(err) != codes.Unauthenticated {
			t.Errorf("%s: a capability keyed with a named token: %v, want Unauthenticated", name, err)
		}
		for _, v := range []string{"Bearer " + aliceToken, "bearer\t" + aliceToken + " ", aliceToken, " " + aliceToken} {
			if err := auth.CheckForwardedAuthorization(v); status.Code(err) != codes.Unauthenticated {
				t.Errorf("%s: forwarding %q: %v, want Unauthenticated", name, v, err)
			}
		}
		if err := auth.CheckForwardedAuthorization("Bearer daemon-token"); err != nil {
			t.Errorf("%s: forwarding the daemon's token: %v", name, err)
		}
	}
}
