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

// Package fakeoidc is an OIDC issuer for tests of the OIDC authenticator: an
// httptest TLS server that serves a discovery document and a JWKS, and signs
// ID tokens with test keys. Nothing here is used outside tests.
package fakeoidc

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	jose "github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
)

// The kids of the keys that New publishes.
const (
	RSAKey = "rsa-1"
	ECKey  = "ec-1"
)

// Issuer is a test OIDC issuer.
type Issuer struct {
	// URL is the issuer, the server's https URL.
	URL string
	// PEM is the trust bundle for the server's certificate.
	PEM []byte

	mu        sync.Mutex
	keys      map[string]jose.JSONWebKey // private keys by kid
	published map[string]bool
	failing   bool
	docIssuer string
	jwksURI   string
	hold      chan struct{}
	discovery int
	jwks      int
	authz     []string
	extra     []json.RawMessage
}

// New starts an issuer that publishes an RSA key (RSAKey, RS256) and an
// ECDSA key (ECKey, ES256).
func New(t testing.TB) *Issuer {
	t.Helper()
	i := &Issuer{keys: map[string]jose.JSONWebKey{}, published: map[string]bool{}}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /.well-known/openid-configuration", i.serveDiscovery)
	mux.HandleFunc("GET /jwks", i.serveJWKS)
	// /moved redirects to the JWKS, for a client that must not follow it.
	mux.Handle("GET /moved", http.RedirectHandler("/jwks", http.StatusFound))
	srv := httptest.NewTLSServer(mux)
	t.Cleanup(srv.Close)
	i.URL = srv.URL
	i.PEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	i.AddKey(t, RSAKey, jose.RS256, true)
	i.AddKey(t, ECKey, jose.ES256, true)
	return i
}

// AddKey makes a key for alg (RS256, RS384 or ES256) with kid, and publishes it in
// the JWKS when publish is set.
func (i *Issuer) AddKey(t testing.TB, kid string, alg jose.SignatureAlgorithm, publish bool) {
	t.Helper()
	var key any
	var err error
	switch alg {
	case jose.RS256, jose.RS384:
		key, err = rsa.GenerateKey(rand.Reader, 2048)
	case jose.ES256:
		key, err = ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	default:
		t.Fatalf("fakeoidc: algorithm %s", alg)
	}
	if err != nil {
		t.Fatal(err)
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	i.keys[kid] = jose.JSONWebKey{Key: key, KeyID: kid, Algorithm: string(alg), Use: "sig"}
	i.published[kid] = publish
}

// Publish publishes the key kid in the JWKS, or removes it when publish is
// not set.
func (i *Issuer) Publish(kid string, publish bool) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.published[kid] = publish
}

// Sign returns a compact JWT of claims signed with the key kid, with kid in
// its header.
func (i *Issuer) Sign(t testing.TB, kid string, claims any) string {
	t.Helper()
	i.mu.Lock()
	k, ok := i.keys[kid]
	i.mu.Unlock()
	if !ok {
		t.Fatalf("fakeoidc: no key %q", kid)
	}
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.SignatureAlgorithm(k.Algorithm), Key: k},
		(&jose.SignerOptions{}).WithType("JWT"))
	if err != nil {
		t.Fatal(err)
	}
	tok, err := jwt.Signed(signer).Claims(claims).Serialize()
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

// SetFailing makes discovery and the JWKS answer 500 while failing is set.
func (i *Issuer) SetFailing(failing bool) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.failing = failing
}

// SetDocument makes the discovery document name issuer and jwksURI. Empty
// values restore the server's own.
func (i *Issuer) SetDocument(issuer, jwksURI string) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.docIssuer, i.jwksURI = issuer, jwksURI
}

// AddRawKey publishes raw, a JSON key as is, in the JWKS next to the
// others.
func (i *Issuer) AddRawKey(raw string) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.extra = append(i.extra, json.RawMessage(raw))
}

// HoldJWKS makes JWKS requests wait until release is called.
func (i *Issuer) HoldJWKS() (release func()) {
	ch := make(chan struct{})
	i.mu.Lock()
	i.hold = ch
	i.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			i.mu.Lock()
			i.hold = nil
			i.mu.Unlock()
			close(ch)
		})
	}
}

// Requests returns how many discovery and JWKS requests the issuer got.
func (i *Issuer) Requests() (discovery, jwks int) {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.discovery, i.jwks
}

// Authorizations returns the Authorization header of each request, in
// order.
func (i *Issuer) Authorizations() []string {
	i.mu.Lock()
	defer i.mu.Unlock()
	return append([]string(nil), i.authz...)
}

func (i *Issuer) serveDiscovery(w http.ResponseWriter, r *http.Request) {
	i.mu.Lock()
	i.discovery++
	i.authz = append(i.authz, r.Header.Get("Authorization"))
	failing := i.failing
	doc := map[string]string{"issuer": i.URL, "jwks_uri": i.URL + "/jwks"}
	if i.docIssuer != "" {
		doc["issuer"] = i.docIssuer
	}
	if i.jwksURI != "" {
		doc["jwks_uri"] = i.jwksURI
	}
	i.mu.Unlock()
	if failing {
		http.Error(w, "down", http.StatusInternalServerError)
		return
	}
	json.NewEncoder(w).Encode(doc)
}

// JWKSJSON returns the current published JWKS document as JSON.
func (i *Issuer) JWKSJSON() []byte {
	i.mu.Lock()
	var keys []any
	for kid, k := range i.keys {
		if i.published[kid] {
			keys = append(keys, k.Public())
		}
	}
	for _, raw := range i.extra {
		keys = append(keys, raw)
	}
	i.mu.Unlock()
	b, _ := json.Marshal(map[string]any{"keys": keys})
	return b
}

func (i *Issuer) serveJWKS(w http.ResponseWriter, r *http.Request) {
	i.mu.Lock()
	i.jwks++
	i.authz = append(i.authz, r.Header.Get("Authorization"))
	hold := i.hold
	i.mu.Unlock()
	if hold != nil {
		<-hold
	}
	i.mu.Lock()
	failing := i.failing
	var keys []any
	for kid, k := range i.keys {
		if i.published[kid] {
			keys = append(keys, k.Public())
		}
	}
	for _, raw := range i.extra {
		keys = append(keys, raw)
	}
	i.mu.Unlock()
	if failing {
		http.Error(w, "down", http.StatusInternalServerError)
		return
	}
	json.NewEncoder(w).Encode(map[string]any{"keys": keys})
}
