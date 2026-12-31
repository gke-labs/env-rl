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
	"crypto/tls"
	"crypto/x509"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode"

	"github.com/gke-labs/env-rl/internal/portproxy"
	"pgregory.net/rapid"
)

// The CA-81 grammar of a policy member, written from CA-5, CA-7 and CA-48
// without the code under test.
var (
	ca81Label       = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)
	ca81TrustDomain = regexp.MustCompile(`^[a-z0-9._-]{1,255}$`)
	ca81Segment     = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)
	ca81Provider    = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)
)

// ca81Grammar reports whether m is a valid policy member (CA-81):
// token:static, anonymous, token:<DNS label>, mtls:spiffe://<td>/<path>,
// mtls:spiffe://<td>/[<path>/]*, oidc:<provider>:<sub> or
// oidc:<provider>:[<sub prefix ending in : or />]*. The length limits apply
// to the member with its "*" replaced by one byte.
func ca81Grammar(m string) bool {
	switch {
	case m == "token:static", m == "anonymous":
		return true
	case strings.HasPrefix(m, "token:"):
		return ca81Label.MatchString(strings.TrimPrefix(m, "token:"))
	case strings.HasPrefix(m, "mtls:spiffe://"):
		id := strings.TrimPrefix(m, "mtls:")
		if len(id) > 2048 {
			return false
		}
		td, path, ok := strings.Cut(strings.TrimPrefix(id, "spiffe://"), "/")
		if !ok || !ca81TrustDomain.MatchString(td) {
			return false
		}
		segs := strings.Split(path, "/")
		if segs[len(segs)-1] == "*" {
			segs = segs[:len(segs)-1]
		}
		for _, s := range segs {
			if s == "." || s == ".." || !ca81Segment.MatchString(s) {
				return false
			}
		}
		return true
	case strings.HasPrefix(m, "oidc:"):
		provider, sub, ok := strings.Cut(strings.TrimPrefix(m, "oidc:"), ":")
		if !ok || !ca81Provider.MatchString(provider) {
			return false
		}
		if p, ok := strings.CutSuffix(sub, "*"); ok {
			if p != "" && !strings.HasSuffix(p, ":") && !strings.HasSuffix(p, "/") {
				return false
			}
			sub = p + "x"
		}
		if sub == "" || len(sub) > 2048 || strings.Contains(sub, "*") {
			return false
		}
		for _, c := range []byte(sub) {
			if c < 0x20 || c == 0x7f {
				return false
			}
		}
		return true
	}
	return false
}

// ca81Matches is the CA-7 match rule: a member that ends in "*" names the
// principals that start with the rest, and another member names itself.
func ca81Matches(member, principal string) bool {
	if p, ok := strings.CutSuffix(member, "*"); ok {
		return strings.HasPrefix(principal, p)
	}
	return principal == member
}

// ca81Producible reports whether an authenticator can return principal:
// mtlsPrincipal for a client certificate with that URI SAN, the OIDC
// provider name and subject checks, or a static or named token. The OIDC
// part stands in for the verifier, which returns
// oidc:<provider>:<sub> after those checks (oidcProvider.verify). It only
// picks the principals to check; ca81Grammar alone decides acceptance.
func ca81Producible(principal string) bool {
	switch {
	case principal == PrincipalStaticToken || principal == PrincipalAnonymous:
		return true
	case strings.HasPrefix(principal, tokenPrincipalPrefix):
		return portproxy.IsDNSLabel(strings.TrimPrefix(principal, tokenPrincipalPrefix))
	case strings.HasPrefix(principal, mtlsPrincipalPrefix):
		u, err := url.Parse(strings.TrimPrefix(principal, mtlsPrincipalPrefix))
		if err != nil {
			return false
		}
		got, ok := mtlsPrincipal(&tls.ConnectionState{PeerCertificates: []*x509.Certificate{{URIs: []*url.URL{u}}}})
		return ok && got == principal
	case strings.HasPrefix(principal, oidcPrincipalPrefix):
		name, sub, ok := strings.Cut(strings.TrimPrefix(principal, oidcPrincipalPrefix), ":")
		return ok && name != "" && validOIDCProviderName(name) && validOIDCSubject(sub)
	}
	return false
}

// ca81Pick draws a string of minLen to maxLen runes from alphabet. A rune
// that appears more often in alphabet is drawn more often.
func ca81Pick(t *rapid.T, label, alphabet string, minLen, maxLen int) string {
	runes := []rune(alphabet)
	n := rapid.IntRange(minLen, maxLen).Draw(t, label+"Len")
	out := make([]rune, n)
	for i := range out {
		out[i] = runes[rapid.IntRange(0, len(runes)-1).Draw(t, label)]
	}
	return string(out)
}

// Mostly valid bytes, with the near misses of each part.
const (
	ca81TDBytes      = "abcxyz019.-_abcxyz019.-_A:@*/%"
	ca81SegmentBytes = "abAZ09.-_abAZ09.-_*:%@ "
	ca81SubBytes     = "abAZ09:/.-_abAZ09:/.-_* \t\x7fé"
)

// drawCA81Member draws a member from the CA-81 grammar, with near misses in
// each part, then a cut that ends it in "*" at a random position, and up to
// two mutations at random positions.
func drawCA81Member(t *rapid.T) string {
	var m string
	head := 0 // bytes of the fixed form at the start, such as "mtls:spiffe://"
	switch rapid.IntRange(0, 8).Draw(t, "kind") {
	case 0:
		m = rapid.SampledFrom([]string{"token:static", "anonymous", "token:", "anonymous:", "static"}).Draw(t, "fixed")
	case 1:
		head = len("token:")
		m = "token:" + ca81Pick(t, "name", "abz09-abz09-A_.*", 0, 66)
	case 2, 3, 4:
		head = len("mtls:spiffe://")
		td := rapid.SampledFrom([]string{"td", "cluster.local", "a-b_c.9"}).Draw(t, "td")
		switch rapid.IntRange(0, 9).Draw(t, "tdKind") {
		case 6:
			td = rapid.SampledFrom([]string{"", "*", "TD", "td:443", "u@td"}).Draw(t, "badTD")
		case 7, 8:
			td = ca81Pick(t, "tdByte", ca81TDBytes, 0, 6)
		case 9:
			td = strings.Repeat("a", rapid.IntRange(254, 256).Draw(t, "tdLen"))
		}
		path := ""
		for i, n := 0, rapid.IntRange(0, 3).Draw(t, "segs"); i < n; i++ {
			seg := rapid.SampledFrom([]string{"ns", "sa", "x.y", "A_b-9"}).Draw(t, "seg")
			switch rapid.IntRange(0, 7).Draw(t, "segKind") {
			case 6:
				seg = rapid.SampledFrom([]string{"", ".", ".."}).Draw(t, "badSeg")
			case 7:
				seg = ca81Pick(t, "segByte", ca81SegmentBytes, 1, 5)
			}
			path += "/" + seg
		}
		star := ""
		if rapid.Bool().Draw(t, "mtlsPrefix") {
			star = rapid.SampledFrom([]string{"/*", "*", ":*"}).Draw(t, "star")
		}
		id := "spiffe://" + td + path
		if rapid.IntRange(0, 4).Draw(t, "longID") == 4 {
			// A last segment that brings the ID, with "*" counted as one
			// byte, to 2,047, 2,048 or 2,049 bytes.
			if n := rapid.IntRange(2047, 2049).Draw(t, "idLen") - len(id) - len(star) - 1; n > 0 {
				id += "/" + strings.Repeat("p", n)
			}
		}
		m = "mtls:" + id + star
	case 5, 6, 7:
		head = len("oidc:")
		provider := rapid.SampledFrom([]string{"c", "cluster", "A.b-9_z"}).Draw(t, "provider")
		switch rapid.IntRange(0, 7).Draw(t, "providerKind") {
		case 6:
			provider = rapid.SampledFrom([]string{"", "*", "a b"}).Draw(t, "badProvider")
		case 7:
			provider = ca81Pick(t, "providerByte", "cAZ09._-cAZ09._-:* ", 0, 4)
		}
		star := ""
		if rapid.Bool().Draw(t, "oidcPrefix") {
			star = rapid.SampledFrom([]string{"*", ":*", "/*"}).Draw(t, "star")
		}
		sub := ca81Pick(t, "sub", ca81SubBytes, 0, 8)
		if rapid.IntRange(0, 4).Draw(t, "longSub") == 4 {
			// A subject that, with "*" counted as one byte, has 2,047,
			// 2,048 or 2,049 bytes.
			sub = strings.Repeat("s", rapid.IntRange(2047, 2049).Draw(t, "subLen")-len(star))
		}
		m = "oidc:" + provider + ":" + sub + star
		if rapid.IntRange(0, 9).Draw(t, "noColon") == 9 {
			m = "oidc:" + provider + rapid.SampledFrom([]string{"", "*"}).Draw(t, "tail")
		}
	case 8:
		prefix := rapid.SampledFrom([]string{"", "token:", "mtls:", "mtls:spiffe://", "oidc:", "spiffe://"}).Draw(t, "rawPrefix")
		m = prefix + ca81Pick(t, "raw", "aZ0:/*.-_ \x00\x7f", 0, 12)
	}
	// A star, an upper-case letter, a ':' or a '/' at a random position, or
	// a dropped rune. Runes keep the member valid UTF-8, as YAML needs. Most
	// mutations land after the fixed form, so they test its body.
	r := []rune(m)
	if head <= len(r) && rapid.IntRange(0, 2).Draw(t, "cut") == 2 {
		// A prefix member cut at any position after the fixed form, such as
		// mtls:spiffe://* or mtls:spiffe://td:*.
		r = append(r[:rapid.IntRange(head, len(r)).Draw(t, "cutAt")], '*')
	}
	n := 0
	if rapid.Bool().Draw(t, "mutate") {
		n = rapid.IntRange(1, 2).Draw(t, "mutations")
	}
	for i := 0; i < n && len(r) > 0; i++ {
		lo := 0
		if head < len(r) && rapid.IntRange(0, 3).Draw(t, "inHead") != 0 {
			lo = head
		}
		pos := rapid.IntRange(lo, len(r)-1).Draw(t, "pos")
		switch rapid.IntRange(0, 4).Draw(t, "mutation") {
		case 0:
			r = slices.Insert(r, pos, '*')
		case 1:
			r[pos] = unicode.ToUpper(r[pos])
		case 2:
			r = slices.Insert(r, pos, ':')
		case 3:
			r = slices.Insert(r, pos, '/')
		case 4:
			r = slices.Delete(r, pos, pos+1)
		}
	}
	return string(r)
}

// ca81Principals returns principals near member: the shortest one a prefix
// member names, longer ones, and near misses that share its prefix up to the
// last ':' or '/'.
func ca81Principals(member string) []string {
	base, isPrefix := strings.CutSuffix(member, "*")
	if !isPrefix {
		return []string{member, member + "x", member[:len(member)-1]}
	}
	out := []string{base, base + "x", base + "x/y", base + "x:y"}
	if cut := strings.TrimRight(base, ":/"); cut != base {
		sep := base[len(cut):]
		out = append(out, cut, cut+"b"+sep+"x")
	}
	return out
}

// ca81Extras are valid members that a binding may hold next to the drawn one.
var ca81Extras = []string{"token:static", "anonymous", "token:bob", "mtls:spiffe://other/ns/*", "oidc:o:x"}

// ca81Policy renders members as one binding of a YAML policy. Each member is
// a double-quoted string with Go's ASCII escapes (\t, \x7f, \u00e9), which
// YAML reads back, so control bytes and DEL reach the member check.
func ca81Policy(members []string) []byte {
	quoted := make([]string, len(members))
	for i, m := range members {
		quoted[i] = strconv.QuoteToASCII(m)
	}
	return []byte("bindings:\n  - members: [" + strings.Join(quoted, ", ") + "]\n    atespaces: ['*']\n")
}

// TestCA81PolicyMemberGrammar checks CA-81: parseAuthzPolicy accepts a member
// exactly when the grammar of ca81Grammar does, also next to valid members,
// and each accepted member names a principal that an authenticator can
// return. Near principals match the binding exactly when the CA-7 rule says
// so.
func TestCA81PolicyMemberGrammar(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		m := drawCA81Member(t)
		members := rapid.SliceOfN(rapid.SampledFrom(ca81Extras), 0, 2).Draw(t, "extras")
		members = slices.Insert(members, rapid.IntRange(0, len(members)).Draw(t, "at"), m)
		p, err := parseAuthzPolicy(ca81Policy(members))
		if want := ca81Grammar(m); (err == nil) != want {
			t.Fatalf("parseAuthzPolicy(members %q) error = %v, want accepted = %v", members, err, want)
		}
		if err != nil {
			return
		}
		named := false
		for _, q := range ca81Principals(m) {
			if !ca81Producible(q) {
				continue
			}
			want := false
			for _, e := range members {
				want = want || ca81Matches(e, q)
			}
			if got := p.names(q); got != want {
				t.Fatalf("members %q name %q = %v, want %v", members, q, got, want)
			}
			named = named || ca81Matches(m, q)
		}
		if !named {
			t.Fatalf("member %q names no principal that an authenticator can return", m)
		}
	})
}

// TestCA81MemberLengthLimits checks the CA-81 length limits at their
// boundaries: a 255-byte trust domain, a 2,048-byte SPIFFE ID and a 2,048-byte
// subject are accepted, one byte more is refused, and a prefix member counts
// its "*" as one byte.
func TestCA81MemberLengthLimits(t *testing.T) {
	td := "spiffe://td/"
	for _, c := range []struct {
		name   string
		member string
		ok     bool
	}{
		{"trust domain 255", "mtls:spiffe://" + strings.Repeat("a", 255) + "/x", true},
		{"trust domain 256", "mtls:spiffe://" + strings.Repeat("a", 256) + "/x", false},
		{"trust domain 255 prefix", "mtls:spiffe://" + strings.Repeat("a", 255) + "/*", true},
		{"trust domain 256 prefix", "mtls:spiffe://" + strings.Repeat("a", 256) + "/*", false},
		{"ID 2048", "mtls:" + td + strings.Repeat("p", 2048-len(td)), true},
		{"ID 2049", "mtls:" + td + strings.Repeat("p", 2049-len(td)), false},
		{"ID 2048 prefix", "mtls:" + td + strings.Repeat("p", 2048-len(td)-2) + "/*", true},
		{"ID 2049 prefix", "mtls:" + td + strings.Repeat("p", 2049-len(td)-2) + "/*", false},
		{"subject 2048", "oidc:c:" + strings.Repeat("s", 2048), true},
		{"subject 2049", "oidc:c:" + strings.Repeat("s", 2049), false},
		{"subject 2048 prefix", "oidc:c:" + strings.Repeat("s", 2046) + "/*", true},
		{"subject 2049 prefix", "oidc:c:" + strings.Repeat("s", 2047) + "/*", false},
	} {
		if ca81Grammar(c.member) != c.ok {
			t.Fatalf("%s: ca81Grammar = %v, want %v", c.name, !c.ok, c.ok)
		}
		if _, err := parseAuthzPolicy(ca81Policy([]string{c.member})); (err == nil) != c.ok {
			t.Errorf("%s: parseAuthzPolicy error = %v, want accepted = %v", c.name, err, c.ok)
		}
	}
}
