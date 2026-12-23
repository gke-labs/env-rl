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
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	stdjson "encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	jose "github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/json"
	"github.com/go-jose/go-jose/v4/jwt"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/yaml"
)

// The timing of the OIDC authenticator (CA-6, CA-23 to CA-26).
const (
	// oidcFetchTimeout bounds each discovery and JWKS request.
	oidcFetchTimeout = 10 * time.Second
	// oidcWaitTimeout bounds how long a request waits for a key refresh.
	oidcWaitTimeout = 10 * time.Second
	// oidcRefreshInterval is the age of the keys after which the next
	// request refreshes them.
	oidcRefreshInterval = time.Hour
	// oidcRetryInterval is the least time between two refreshes of one
	// provider after an unknown kid or a refresh that failed.
	oidcRetryInterval = time.Minute
	// oidcKeysMaxAge is how long the keys of the last refresh that worked
	// verify tokens while later refreshes fail.
	oidcKeysMaxAge = 24 * time.Hour
	// oidcSkew is the clock skew allowed for exp, nbf and iat.
	oidcSkew = 60 * time.Second
	// oidcMaxBody bounds a discovery document and a JWKS.
	oidcMaxBody = 1 << 20
	// maxOIDCTokenBytes bounds a bearer JWT before base64 and JSON decoding.
	maxOIDCTokenBytes = 16 << 10
	// maxOIDCSubjectBytes bounds sub, matching maxSPIFFEIDLen.
	maxOIDCSubjectBytes = 2048
)

// oidcAlgorithms are the signature algorithms a token may use. go-jose
// refuses every other one, alg none and the HMAC algorithms included.
var oidcAlgorithms = []jose.SignatureAlgorithm{jose.RS256, jose.ES256}

// oidcConfig is the -oidc-config-file. It uses the keys of Substrate's
// ateapi authentication config, so an operator can copy a provider.
type oidcConfig struct {
	JWTProviders []oidcProviderConfig `json:"jwtProviders"`
}

type oidcProviderConfig struct {
	// Name is the <provider> of the principal oidc:<provider>:<sub>.
	Name   string `json:"name"`
	Issuer string `json:"issuer"`
	// Audiences are the aud values the provider's tokens may hold.
	Audiences []string `json:"audiences"`
	// CertificateAuthorityFile, when set, is the only trust bundle for the
	// issuer's TLS. It is read again for each discovery and JWKS request.
	CertificateAuthorityFile string `json:"certificateAuthorityFile,omitempty"`
	// DiscoveryTokenFile, when set, holds a bearer token for the discovery
	// and JWKS requests. It is read again for each of them.
	DiscoveryTokenFile string `json:"discoveryTokenFile,omitempty"`
}

// parseOIDCConfig parses and checks an -oidc-config-file (CA-27). It does
// no I/O.
func parseOIDCConfig(b []byte) (*oidcConfig, error) {
	if err := checkSingleOIDCYAMLDoc(b); err != nil {
		return nil, err
	}
	if err := checkExactOIDCKeys(b); err != nil {
		return nil, err
	}
	var cfg oidcConfig
	if err := yaml.UnmarshalStrict(b, &cfg); err != nil {
		return nil, fmt.Errorf("parsing: %w", err)
	}
	if len(cfg.JWTProviders) == 0 {
		return nil, errors.New("jwtProviders must hold at least one provider")
	}
	names := map[string]bool{}
	issuers := map[string]bool{}
	for i, p := range cfg.JWTProviders {
		field := fmt.Sprintf("jwtProviders[%d]", i)
		switch {
		case p.Name == "":
			return nil, fmt.Errorf("%s.name is required", field)
		case !validOIDCProviderName(p.Name):
			return nil, fmt.Errorf("%s.name %q must use only letters, digits, '.', '-' or '_'", field, p.Name)
		case names[p.Name]:
			return nil, fmt.Errorf("%s.name %q is not unique", field, p.Name)
		}
		names[p.Name] = true
		u, err := url.Parse(p.Issuer)
		if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.ContainsAny(p.Issuer, "?#") {
			return nil, fmt.Errorf("%s.issuer %q must be an https URL without user info, query or fragment", field, p.Issuer)
		}
		if issuers[p.Issuer] {
			return nil, fmt.Errorf("%s.issuer %q is not unique", field, p.Issuer)
		}
		issuers[p.Issuer] = true
		if len(p.Audiences) == 0 {
			return nil, fmt.Errorf("%s.audiences must hold at least one audience", field)
		}
		for _, a := range p.Audiences {
			if a == "" {
				return nil, fmt.Errorf("%s.audiences must not hold an empty audience", field)
			}
		}
		if p.DiscoveryTokenFile != "" && p.CertificateAuthorityFile == "" {
			return nil, fmt.Errorf("%s.discoveryTokenFile needs certificateAuthorityFile", field)
		}
	}
	return &cfg, nil
}

// OIDCConfig is a checked -oidc-config-file (CA-27).
type OIDCConfig struct {
	inner *oidcConfig
}

// ParseOIDCConfig parses an -oidc-config-file and runs the start checks of
// CA-27 on it. It does no I/O.
func ParseOIDCConfig(data []byte) (*OIDCConfig, error) {
	cfg, err := parseOIDCConfig(data)
	if err != nil {
		return nil, err
	}
	return &OIDCConfig{inner: cfg}, nil
}

// OIDCProviderFiles are the local files that a provider of an
// -oidc-config-file reads; empty when unset.
type OIDCProviderFiles struct {
	Name, CertificateAuthorityFile, DiscoveryTokenFile string
}

// ProviderFiles returns the local files of each provider, in file order.
func (c *OIDCConfig) ProviderFiles() []OIDCProviderFiles {
	out := make([]OIDCProviderFiles, 0, len(c.inner.JWTProviders))
	for _, p := range c.inner.JWTProviders {
		out = append(out, OIDCProviderFiles{Name: p.Name, CertificateAuthorityFile: p.CertificateAuthorityFile, DiscoveryTokenFile: p.DiscoveryTokenFile})
	}
	return out
}

func validOIDCProviderName(name string) bool {
	for i := 0; i < len(name); i++ {
		c := name[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '-' || c == '_') {
			return false
		}
	}
	return true
}

func validOIDCSubject(sub string) bool {
	if sub == "" || len(sub) > maxOIDCSubjectBytes {
		return false
	}
	for i := 0; i < len(sub); i++ {
		if sub[i] < 0x20 || sub[i] == 0x7f {
			return false
		}
	}
	return true
}

// checkSingleOIDCYAMLDoc reports an error when data holds more than one YAML
// document, because sigs.k8s.io/yaml reads only the first.
func checkSingleOIDCYAMLDoc(data []byte) error {
	trimmed := bytes.TrimPrefix(data, []byte("\xef\xbb\xbf"))
	r := k8syaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(trimmed)))
	docs := 0
	for {
		doc, err := r.Read()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("parsing: %w", err)
		}
		j, err := yaml.YAMLToJSONStrict(doc)
		if err != nil {
			// Let yaml.UnmarshalStrict report syntax errors on the first document.
			if docs == 0 {
				return nil
			}
			return errors.New("config file holds more than one YAML document")
		}
		if string(bytes.TrimSpace(j)) == "null" {
			continue
		}
		docs++
		if docs > 1 {
			return errors.New("config file holds more than one YAML document")
		}
	}
}

// checkExactOIDCKeys rejects keys whose case differs from the schema, which
// encoding/json would otherwise match without case.
func checkExactOIDCKeys(data []byte) error {
	j, err := yaml.YAMLToJSONStrict(data)
	if err != nil {
		return fmt.Errorf("parsing: %w", err)
	}
	var raw map[string]any
	if err := stdjson.Unmarshal(j, &raw); err != nil {
		return nil
	}
	for k := range raw {
		if k != "jwtProviders" {
			return fmt.Errorf("parsing: unknown field %q", k)
		}
	}
	providers, ok := raw["jwtProviders"].([]any)
	if !ok {
		return nil
	}
	for _, item := range providers {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		for k := range m {
			switch k {
			case "name", "issuer", "audiences", "certificateAuthorityFile", "discoveryTokenFile":
			default:
				return fmt.Errorf("parsing: unknown field %q", k)
			}
		}
	}
	return nil
}

// OIDCAuth verifies OIDC ID tokens for the Authenticator, with the
// providers of an -oidc-config-file. It fetches each provider's discovery
// document and keys on the first token for it, and again when the keys are
// an hour old or a token names an unknown kid.
type OIDCAuth struct {
	providers map[string]*oidcProvider // by issuer
	now       func() time.Time
}

// NewOIDCAuthFromFile reads and checks the -oidc-config-file at path. The
// file is read once. It fetches nothing: an issuer that is down does not
// stop the server, and its tokens fail until discovery works.
func NewOIDCAuthFromFile(path string) (*OIDCAuth, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("apiservice: reading OIDC config file: %w", err)
	}
	cfg, err := parseOIDCConfig(b)
	if err != nil {
		return nil, fmt.Errorf("apiservice: OIDC config file %q: %w", path, err)
	}
	return newOIDCAuth(cfg, time.Now), nil
}

func newOIDCAuth(cfg *oidcConfig, now func() time.Time) *OIDCAuth {
	a := &OIDCAuth{providers: map[string]*oidcProvider{}, now: now}
	for _, p := range cfg.JWTProviders {
		a.providers[p.Issuer] = &oidcProvider{cfg: p, now: now, fetchTimeout: oidcFetchTimeout}
	}
	return a
}

// verify returns the principal oidc:<provider>:<sub> of raw, a JWT. When it
// refuses raw it returns a reason for the server log instead. A reason
// holds no part of raw beyond a configured provider name, so the refusal
// log's per-reason map stays small.
func (a *OIDCAuth) verify(ctx context.Context, raw string) (principal, reason string) {
	if len(raw) > maxOIDCTokenBytes {
		return "", "a bearer token above the size limit"
	}
	tok, err := jwt.ParseSigned(raw, oidcAlgorithms)
	if err != nil || len(tok.Headers) != 1 {
		return "", "a bearer token that is not an RS256 or ES256 JWT"
	}
	var unverified jwt.Claims
	if err := tok.UnsafeClaimsWithoutVerification(&unverified); err != nil {
		return "", "a JWT whose claims do not parse"
	}
	p := a.providers[unverified.Issuer]
	if p == nil {
		return "", "a JWT from an issuer that no OIDC provider names"
	}
	header := tok.Headers[0]
	keys, reason := p.keysFor(ctx, header.KeyID)
	if reason != "" {
		return "", fmt.Sprintf("a JWT of OIDC provider %q: %s", p.cfg.Name, reason)
	}
	var claims jwt.Claims
	verified := false
	for _, k := range keys {
		if k.Algorithm != "" && k.Algorithm != header.Algorithm {
			continue
		}
		if tok.Claims(k.Key, &claims) == nil {
			verified = true
			break
		}
	}
	if !verified {
		return "", fmt.Sprintf("a JWT of OIDC provider %q whose signature no key of the provider verifies", p.cfg.Name)
	}
	if claims.Expiry == nil {
		return "", fmt.Sprintf("a JWT of OIDC provider %q without exp", p.cfg.Name)
	}
	err = claims.ValidateWithLeeway(jwt.Expected{
		Issuer:      p.cfg.Issuer,
		AnyAudience: p.cfg.Audiences,
		Time:        a.now(),
	}, oidcSkew)
	if err != nil {
		return "", fmt.Sprintf("a JWT of OIDC provider %q: %v", p.cfg.Name, err)
	}
	if !validOIDCSubject(claims.Subject) {
		return "", fmt.Sprintf("a JWT of OIDC provider %q with a missing or invalid sub", p.cfg.Name)
	}
	return oidcPrincipalPrefix + p.cfg.Name + ":" + claims.Subject, ""
}

// canAuthenticate reports whether verify could return principal: it has the
// form oidc:<provider>:<sub>, a provider has that name, and sub is valid.
// The port proxy checks it for a v2 port capability (CA-70).
func (a *OIDCAuth) canAuthenticate(principal string) bool {
	name, sub, ok := strings.Cut(strings.TrimPrefix(principal, oidcPrincipalPrefix), ":")
	if !ok || !validOIDCSubject(sub) {
		return false
	}
	for _, p := range a.providers {
		if p.cfg.Name == name {
			return true
		}
	}
	return false
}

// isProviderToken reports whether value, an Authorization value the port
// proxy would forward, is a JWT, as "Bearer <JWT>" or bare, whose iss is a
// provider's issuer and whose aud holds one of that provider's audiences
// (CA-35). It reads the claims without a signature check: it only decides
// not to forward the value. It decodes them with go-jose's JSON package, as
// verify does, so both read the same iss and aud.
func (a *OIDCAuth) isProviderToken(value string) bool {
	raw, ok := bearerToken(value)
	if !ok {
		raw = strings.TrimSpace(value)
	}
	// verify refuses tokens above maxOIDCTokenBytes too, so an oversized header
	// cannot authenticate to ate-env-api.
	if len(raw) > maxOIDCTokenBytes {
		return false
	}
	parts := strings.Split(raw, ".")
	if len(parts) != 3 {
		return false
	}
	payload, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(parts[1], "="))
	if err != nil {
		return false
	}
	var claims struct {
		Issuer   string       `json:"iss"`
		Audience jwt.Audience `json:"aud"`
	}
	if json.Unmarshal(payload, &claims) != nil {
		return false
	}
	p := a.providers[claims.Issuer]
	if p == nil {
		return false
	}
	for _, aud := range p.cfg.Audiences {
		if claims.Audience.Contains(aud) {
			return true
		}
	}
	return false
}

// oidcProvider holds the keys of one provider and refreshes them.
type oidcProvider struct {
	cfg          oidcProviderConfig
	now          func() time.Time
	fetchTimeout time.Duration

	mu        sync.Mutex
	keys      []jose.JSONWebKey
	fetchedAt time.Time     // end of the last refresh that worked
	triedAt   time.Time     // start of the last refresh
	inflight  chan struct{} // closed when the running refresh ends; nil without one
}

// keysFor returns the provider's keys that can verify a token with kid,
// all keys when kid is empty. It refreshes the keys when none was tried
// yet, when they are an hour old, or when none has kid, at most once per
// minute after the last try in the latter two cases. Concurrent requests
// share one refresh. A request waits for it, at most 10 seconds, only when
// the current keys cannot serve it: none has kid, or none is younger than
// 24 hours. Keys verify tokens for 24 hours after the refresh that fetched
// them.
func (p *oidcProvider) keysFor(ctx context.Context, kid string) ([]jose.JSONWebKey, string) {
	now := p.now()
	p.mu.Lock()
	retry := now.Sub(p.triedAt) >= oidcRetryInterval
	usable := !p.fetchedAt.IsZero() && now.Sub(p.fetchedAt) < oidcKeysMaxAge && len(matchKeys(p.keys, kid)) > 0
	if p.inflight == nil && (p.triedAt.IsZero() || (retry && (!usable || now.Sub(p.fetchedAt) >= oidcRefreshInterval))) {
		p.startRefresh(now)
	}
	var wait chan struct{}
	if !usable {
		wait = p.inflight
	}
	p.mu.Unlock()

	if wait != nil {
		timer := time.NewTimer(oidcWaitTimeout)
		select {
		case <-wait:
		case <-timer.C:
		case <-ctx.Done():
		}
		timer.Stop()
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fetchedAt.IsZero() {
		return nil, "no keys yet: discovery or the JWKS fetch has not worked (see the log)"
	}
	if p.now().Sub(p.fetchedAt) >= oidcKeysMaxAge {
		return nil, "its keys are older than 24 hours: no refresh worked since (see the log)"
	}
	keys := matchKeys(p.keys, kid)
	if len(keys) == 0 {
		return nil, "no key of the provider has the token's kid"
	}
	return keys, ""
}

func matchKeys(keys []jose.JSONWebKey, kid string) []jose.JSONWebKey {
	if kid == "" {
		return keys
	}
	var out []jose.JSONWebKey
	for _, k := range keys {
		if k.KeyID == kid {
			out = append(out, k)
		}
	}
	return out
}

// startRefresh starts a refresh. p.mu is held. The refresh does not use a
// request's context: a request that leaves does not end the refresh that
// others wait for.
func (p *oidcProvider) startRefresh(now time.Time) {
	p.triedAt = now
	done := make(chan struct{})
	p.inflight = done
	go func() {
		keys, err := p.fetchKeys()
		p.mu.Lock()
		defer p.mu.Unlock()
		if err != nil {
			log.Printf("apiservice: OIDC provider %q: refreshing keys: %v", p.cfg.Name, err)
		} else {
			p.keys, p.fetchedAt = keys, p.now()
		}
		p.inflight = nil
		close(done)
	}()
}

// fetchKeys fetches the discovery document and the keys of its jwks_uri
// (CA-23, CA-24).
func (p *oidcProvider) fetchKeys() ([]jose.JSONWebKey, error) {
	client, err := p.httpClient()
	if err != nil {
		return nil, err
	}
	defer client.CloseIdleConnections()
	var doc struct {
		Issuer  string `json:"issuer"`
		JWKSURI string `json:"jwks_uri"`
	}
	if err := p.getJSON(client, strings.TrimSuffix(p.cfg.Issuer, "/")+"/.well-known/openid-configuration", &doc); err != nil {
		return nil, fmt.Errorf("discovery: %w", err)
	}
	if doc.Issuer != p.cfg.Issuer {
		return nil, fmt.Errorf("discovery: the document's issuer %q is not %q", doc.Issuer, p.cfg.Issuer)
	}
	u, err := url.Parse(doc.JWKSURI)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil {
		return nil, fmt.Errorf("discovery: jwks_uri %q is not an https URL", doc.JWKSURI)
	}
	// Each key is decoded on its own: a key of a type go-jose does not know
	// is skipped, as RFC 7517 section 5 asks, and does not fail the others.
	var set struct {
		Keys []json.RawMessage `json:"keys"`
	}
	if err := p.getJSON(client, doc.JWKSURI, &set); err != nil {
		return nil, fmt.Errorf("JWKS: %w", err)
	}
	var keys []jose.JSONWebKey
	for _, raw := range set.Keys {
		var k jose.JSONWebKey
		if k.UnmarshalJSON(raw) != nil || (k.Use != "" && k.Use != "sig") {
			continue
		}
		switch k.Key.(type) {
		case *rsa.PublicKey, *ecdsa.PublicKey:
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return nil, fmt.Errorf("JWKS %s holds no RSA or ECDSA public signing key", doc.JWKSURI)
	}
	return keys, nil
}

// httpClient returns a client for the issuer. With certificateAuthorityFile
// it trusts that file alone, read now. It follows no redirect.
func (p *oidcProvider) httpClient() (*http.Client, error) {
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if f := p.cfg.CertificateAuthorityFile; f != "" {
		b, err := os.ReadFile(f)
		if err != nil {
			return nil, fmt.Errorf("reading certificateAuthorityFile: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(b) {
			return nil, fmt.Errorf("certificateAuthorityFile %q holds no PEM certificate", f)
		}
		tlsCfg.RootCAs = pool
	}
	return &http.Client{
		Transport: &http.Transport{Proxy: http.ProxyFromEnvironment, TLSClientConfig: tlsCfg},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}, nil
}

// getJSON GETs u within 10 seconds, with the discovery token when the
// provider has one, read now, and decodes the 200 answer into out.
func (p *oidcProvider) getJSON(client *http.Client, u string, out any) error {
	timeout := p.fetchTimeout
	if timeout <= 0 {
		timeout = oidcFetchTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	if f := p.cfg.DiscoveryTokenFile; f != "" {
		b, err := os.ReadFile(f)
		if err != nil {
			return fmt.Errorf("reading discoveryTokenFile: %w", err)
		}
		tok := strings.TrimSpace(string(b))
		if tok == "" {
			return fmt.Errorf("discoveryTokenFile %q is empty", f)
		}
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: %s", u, resp.Status)
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, oidcMaxBody+1))
	if err != nil {
		return fmt.Errorf("GET %s: %w", u, err)
	}
	if len(b) > oidcMaxBody {
		return fmt.Errorf("GET %s: the answer is larger than %d bytes", u, oidcMaxBody)
	}
	if err := json.Unmarshal(b, out); err != nil {
		return fmt.Errorf("GET %s: %w", u, err)
	}
	return nil
}
