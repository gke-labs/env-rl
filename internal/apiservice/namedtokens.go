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
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"

	"github.com/agent-substrate/env/internal/portproxy"
)

// tokenPrincipalPrefix is the prefix of the static token's principal and of
// each named token's, "token:<name>".
const tokenPrincipalPrefix = "token:"

// minNamedTokenLen is the shortest named token -auth-tokens-file accepts
// (CA-44).
const minNamedTokenLen = 16

// NamedTokens holds the tokens of -auth-tokens-file, each with a name and the
// principal "token:<name>", for the Authenticator. Each lookup checks the
// file's stat and parses the file again when it changed. A change that fails
// to read or parse keeps the last good tokens and is logged (CA-46).
type NamedTokens struct {
	path string
	logf func(format string, args ...any)

	mu      sync.Mutex
	tokens  []namedToken
	stat    os.FileInfo // the stat of the last good read
	bad     os.FileInfo // the stat of the last read that failed to parse
	lastErr string      // the last error logged, cleared on a good read
}

type namedToken struct {
	principal string
	digest    [sha256.Size]byte // SHA-256 of the token
}

// NewNamedTokensFromFile reads and checks path (CA-44). logf gets the
// reload messages.
func NewNamedTokensFromFile(path string, logf func(format string, args ...any)) (*NamedTokens, error) {
	if path == "" {
		return nil, errors.New("apiservice: named tokens file path is required")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	b, err := io.ReadAll(f)
	if err != nil {
		return nil, err
	}
	tokens, err := parseNamedTokens(b)
	if err == nil && len(tokens) == 0 {
		err = errors.New("no token")
	}
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return &NamedTokens{path: path, logf: logf, tokens: tokens, stat: fi}, nil
}

// parseNamedTokens parses <name>: <token> lines (CA-44). Errors name the
// line and never a name: a line written token first would put the token in
// the error.
func parseNamedTokens(data []byte) ([]namedToken, error) {
	var out []namedToken
	names := map[string]int{}
	tokens := map[string]int{}
	for i, line := range strings.Split(string(data), "\n") {
		n := i + 1
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, token, ok := strings.Cut(line, ":")
		if !ok {
			return nil, fmt.Errorf("line %d: want <name>: <token>", n)
		}
		name, token = strings.TrimSpace(name), strings.TrimSpace(token)
		if !portproxy.IsDNSLabel(name) || name == "static" {
			return nil, fmt.Errorf("line %d: the name is not a DNS label other than static", n)
		}
		if !validNamedToken(token) {
			return nil, fmt.Errorf("line %d: the token is not %d or more characters of letters, digits, -._~+/ before optional trailing =", n, minNamedTokenLen)
		}
		if prev, ok := names[name]; ok {
			return nil, fmt.Errorf("line %d: the name repeats line %d", n, prev)
		}
		if prev, ok := tokens[token]; ok {
			return nil, fmt.Errorf("line %d: the token is also on line %d", n, prev)
		}
		names[name], tokens[token] = n, n
		out = append(out, namedToken{principal: tokenPrincipalPrefix + name, digest: sha256.Sum256([]byte(token))})
	}
	return out, nil
}

// validNamedToken reports whether t is an RFC 6750 b64token of at least
// minNamedTokenLen characters before optional trailing "=": letters, digits,
// -._~+/, then optional "=".
func validNamedToken(t string) bool {
	body := strings.TrimRight(t, "=")
	if len(body) < minNamedTokenLen {
		return false
	}
	for i := 0; i < len(body); i++ {
		c := body[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case c == '-' || c == '.' || c == '_' || c == '~' || c == '+' || c == '/':
		default:
			return false
		}
	}
	return true
}

// current returns the tokens, parsing the file again when its stat changed
// (CA-46). It compares the stat as BearerAuth.expectedToken does and stores
// the new stat only after a good read (and the bad stat only after a read
// that failed to parse, so an unreadable file is retried). Like BearerAuth,
// an in-place rewrite that keeps the size and the modification time is
// missed, and a partial write can be read mid-write; a writer replaces the
// file atomically, as a Secret swap does. A changed file with no token revokes
// every token. A missing file keeps the last tokens: a Secret update swaps
// the file and never removes it.
func (n *NamedTokens) current() []namedToken {
	fi, err := os.Stat(n.path)
	n.mu.Lock()
	defer n.mu.Unlock()
	if err != nil {
		n.logReloadErr(err)
		return n.tokens
	}
	if sameStat(n.stat, fi) {
		n.bad, n.lastErr = nil, ""
		return n.tokens
	}
	if sameStat(n.bad, fi) {
		return n.tokens
	}
	f, err := os.Open(n.path)
	if err != nil {
		n.logReloadErr(err)
		return n.tokens
	}
	defer f.Close()
	fi, err = f.Stat()
	if err != nil {
		n.logReloadErr(err)
		return n.tokens
	}
	if sameStat(n.stat, fi) {
		n.bad, n.lastErr = nil, ""
		return n.tokens
	}
	if sameStat(n.bad, fi) {
		return n.tokens
	}
	b, err := io.ReadAll(f)
	if err != nil {
		n.logReloadErr(err)
		return n.tokens
	}
	tokens, err := parseNamedTokens(b)
	if err != nil {
		n.bad = fi
		n.logReloadErr(err)
		return n.tokens
	}
	n.tokens, n.stat, n.bad, n.lastErr = tokens, fi, nil, ""
	n.logf("apiservice: -auth-tokens-file: loaded %d tokens", len(tokens))
	return n.tokens
}

func (n *NamedTokens) logReloadErr(err error) {
	if msg := err.Error(); msg != n.lastErr {
		n.lastErr = msg
		n.logf("apiservice: -auth-tokens-file: %v; keeping the last %d tokens", err, len(n.tokens))
	}
}

// digestOf returns the SHA-256 of the current token of principal,
// "token:<name>", for the token binding of a v2 port capability (CA-71,
// CA-78).
func (n *NamedTokens) digestOf(principal string) ([sha256.Size]byte, bool) {
	for _, t := range n.current() {
		if t.principal == principal {
			return t.digest, true
		}
	}
	return [sha256.Size]byte{}, false
}

// lookup returns the principal of token. It compares the SHA-256 of token
// with that of every named token in constant time, with no early exit, so
// the time shows neither a token's length nor which one matched.
func (n *NamedTokens) lookup(token string) (string, bool) {
	got := sha256.Sum256([]byte(token))
	principal := ""
	for _, t := range n.current() {
		if subtle.ConstantTimeCompare(got[:], t.digest[:]) == 1 {
			principal = t.principal
		}
	}
	return principal, principal != ""
}
