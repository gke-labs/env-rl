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
	"crypto/subtle"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/agent-substrate/env/internal/portproxy"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// BearerAuth checks callers' bearer tokens against the static token, loaded
// either from a static string or from a token file, for the Authenticator.
// The file is read again when it changes, so rotated Secret mounts take
// effect without a restart.
type BearerAuth struct {
	token     string
	tokenFile string

	mu     sync.Mutex
	cached string      // the token last read from tokenFile
	stat   os.FileInfo // tokenFile's stat when cached was read
}

// NewBearerAuth creates a BearerAuth that requires the given static token.
func NewBearerAuth(token string) (*BearerAuth, error) {
	token = strings.TrimSpace(token)
	if token == "" {
		return nil, errors.New("apiservice: bearer token must not be empty")
	}
	return &BearerAuth{token: token}, nil
}

// NewBearerAuthFromFile creates a BearerAuth backed by path, validating at
// construction time that path is readable and non-empty.
func NewBearerAuthFromFile(path string) (*BearerAuth, error) {
	if path == "" {
		return nil, errors.New("apiservice: bearer token file path is required")
	}
	auth := &BearerAuth{tokenFile: path}
	if _, err := auth.expectedToken(); err != nil {
		return nil, err
	}
	return auth, nil
}

// expectedToken returns the static token, or the token file's content. Each
// check stats the file, and reads it only when the stat changed: another file
// in its place (a Kubernetes Secret update swaps a symlink), a new
// modification time or a new size. An in-place rewrite that keeps the size and
// the modification time is missed, for example a token of the same length
// written within one second on a filesystem with one-second timestamps. Secret
// updates replace the file, which the cache detects.
func (a *BearerAuth) expectedToken() (string, error) {
	if a.tokenFile == "" {
		return a.token, nil
	}
	fi, err := os.Stat(a.tokenFile)
	if err != nil {
		return "", fmt.Errorf("apiservice: reading bearer token file %q: %w", a.tokenFile, err)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.stat != nil && os.SameFile(a.stat, fi) && a.stat.ModTime().Equal(fi.ModTime()) && a.stat.Size() == fi.Size() {
		return a.cached, nil
	}
	b, err := os.ReadFile(a.tokenFile)
	if err != nil {
		return "", fmt.Errorf("apiservice: reading bearer token file %q: %w", a.tokenFile, err)
	}
	tok := strings.TrimSpace(string(b))
	if tok == "" {
		return "", fmt.Errorf("apiservice: bearer token file %q is empty", a.tokenFile)
	}
	a.cached, a.stat = tok, fi
	return tok, nil
}

// errVerify is what a caller gets when the server cannot load its own token.
// The details name the token file, thus they go to the server log only.
var errVerify = status.Error(codes.Internal, "internal error")

func (a *BearerAuth) checkHeader(authHeader string) error {
	got, ok := bearerToken(authHeader)
	if !ok {
		return status.Error(codes.Unauthenticated, "missing or invalid bearer token")
	}
	want, err := a.expectedToken()
	if err != nil {
		log.Printf("apiservice: verifying bearer token: %v", err)
		return errVerify
	}
	if subtle.ConstantTimeCompare([]byte(got), []byte(want)) != 1 {
		return status.Error(codes.Unauthenticated, "missing or invalid bearer token")
	}
	return nil
}

// bearerToken returns the token of an Authorization value "Bearer <token>".
// The scheme is case-insensitive (RFC 7235), and any whitespace can separate
// it from the token.
func bearerToken(value string) (string, bool) {
	value = strings.TrimSpace(value)
	i := strings.IndexFunc(value, unicode.IsSpace)
	if i < 0 || !strings.EqualFold(value[:i], "Bearer") {
		return "", false
	}
	tok := strings.TrimSpace(value[i:])
	return tok, tok != ""
}

// Check reports whether value, an Authorization header value, carries the
// expected bearer token. The port proxy calls it for forwarded requests.
func (a *BearerAuth) Check(value string) error {
	return a.checkHeader(value)
}

// CheckCapability reports whether capability is a valid port capability for
// atespace/id:port, signed with the expected bearer token (see
// portproxy.CapabilityUser). The port proxy calls it for WebSocket upgrades.
func (a *BearerAuth) CheckCapability(capability, atespace, id string, port int) error {
	want, err := a.expectedToken()
	if err != nil {
		log.Printf("apiservice: verifying port capability: %v", err)
		return errVerify
	}
	if portproxy.VerifyCapability(want, capability, atespace, id, port, time.Now()) != nil {
		return status.Error(codes.Unauthenticated, "invalid port capability")
	}
	return nil
}

// The principals of the callers that the static token or no authenticator
// let in. A named token of -auth-tokens-file gives "token:<name>", a client
// certificate "mtls:" and its SPIFFE ID, and an OIDC ID token
// "oidc:<provider>:<sub>". Without an authenticator, gRPC and MCP
// carry PrincipalAnonymous, and the port proxy leaves Options.Authenticate
// unset while passing PrincipalAnonymous to Options.Authorize when a policy
// is set.
const (
	PrincipalStaticToken = "token:static"
	PrincipalAnonymous   = "anonymous"
	mtlsPrincipalPrefix  = "mtls:"

	spiffeSchemePrefix = "spiffe://"
	maxSPIFFEIDLen     = 2048
	maxTrustDomainLen  = 255
)

// attrEnduserID is the OpenTelemetry attribute of the caller's principal on
// the server span (CA-37).
const attrEnduserID = attribute.Key("enduser.id")

// errUnauthenticated is what a caller gets for any credential that no
// authenticator accepts. The message is the one of the static token check,
// thus a caller learns nothing about which authenticators are on.
var errUnauthenticated = status.Error(codes.Unauthenticated, "missing or invalid bearer token")

type principalKey struct{}

// PrincipalFromContext returns the principal that the Authenticator gave the
// request of ctx.
func PrincipalFromContext(ctx context.Context) (string, bool) {
	p, ok := ctx.Value(principalKey{}).(string)
	return p, ok
}

// Authenticator is the authenticator chain of gRPC, MCP and the port proxy.
// It returns the principal of a request: "mtls:<SPIFFE ID>" for a verified
// client certificate, "token:static" for the static token, "token:<name>"
// for a named token, "oidc:<provider>:<sub>" for an OIDC ID token, and
// "anonymous" without an authenticator.
type Authenticator struct {
	token       *BearerAuth         // nil without -auth-token-file
	named       *NamedTokens        // nil without -auth-tokens-file
	clientCerts bool                // -tls-client-ca-file: the listener verifies client certificates
	oidc        *OIDCAuth           // nil without -oidc-config-file
	capKeys     *PortCapabilityKeys // nil without -port-capability-key-file
	refusals    refusalLog
}

// NewAuthenticator returns the chain of token, nil without a static token,
// of named, nil without named tokens, of the client certificates that the
// listener verifies when clientCerts is set, and of oidc, nil without OIDC
// providers. capKeys, nil without -port-capability-key-file, verify v2 port
// capabilities.
func NewAuthenticator(token *BearerAuth, named *NamedTokens, clientCerts bool, oidc *OIDCAuth, capKeys *PortCapabilityKeys) *Authenticator {
	return &Authenticator{token: token, named: named, clientCerts: clientCerts, oidc: oidc, capKeys: capKeys}
}

// Enabled reports whether a has an authenticator. Without one, each request
// is "anonymous".
func (a *Authenticator) Enabled() bool {
	return a.token != nil || a.named != nil || a.clientCerts || a.oidc != nil
}

// Authenticate returns the principal of a request. state is the TLS state of
// its connection, nil in plaintext, and authorization holds the values of
// its API credential (Authorization on gRPC and MCP). A client certificate
// next to an API credential is refused (CA-14). Without a certificate the
// first credential value goes to the static token, then to the named tokens
// (CA-45), then to the OIDC providers (CA-13). ctx bounds the wait for an
// OIDC key refresh.
func (a *Authenticator) Authenticate(ctx context.Context, state *tls.ConnectionState, authorization []string) (string, error) {
	return a.authenticate(ctx, state, authorization, "")
}

func (a *Authenticator) authenticate(ctx context.Context, state *tls.ConnectionState, authorization []string, remoteAddr string) (string, error) {
	if a.clientCerts && state != nil && len(state.PeerCertificates) > 0 {
		if len(authorization) > 0 {
			a.refusals.log("a client certificate next to an API credential", remoteAddr)
			return "", errUnauthenticated
		}
		p, ok := mtlsPrincipal(state)
		if !ok {
			a.refusals.log("a client certificate without exactly one URI SAN that is a SPIFFE ID", remoteAddr)
			return "", errUnauthenticated
		}
		return p, nil
	}
	if !a.Enabled() {
		return PrincipalAnonymous, nil
	}
	var value string
	if len(authorization) > 0 {
		value = authorization[0]
	}
	if a.token != nil {
		// The static token comes first: it is never verified as a JWT.
		err := a.token.checkHeader(value)
		if err == nil {
			return PrincipalStaticToken, nil
		}
		if status.Code(err) == codes.Internal {
			return "", err
		}
	}
	bearer, ok := bearerToken(value)
	if !ok {
		return "", errUnauthenticated
	}
	if a.named != nil {
		if p, ok := a.named.lookup(bearer); ok {
			return p, nil
		}
	}
	if a.oidc == nil {
		return "", errUnauthenticated
	}
	principal, reason := a.oidc.verify(ctx, bearer)
	if reason != "" {
		a.refusals.log(reason, remoteAddr)
		return "", errUnauthenticated
	}
	return principal, nil
}

// mtlsPrincipal returns "mtls:" and the SPIFFE ID of the verified leaf
// certificate of state. The leaf must have exactly one URI SAN, a valid
// SPIFFE ID with a non-empty path (CA-5): spiffe://<trust-domain>/<path>, at
// most 2,048 bytes, trust domain of 1 to 255 bytes using a-z, 0-9, ., - and
// _ (no port or user info), non-empty path segments using ASCII letters,
// digits, ., - and _ with no "." or ".." segment, and no query or fragment.
// Thus one identity has one principal string. No other field names a
// principal.
func mtlsPrincipal(state *tls.ConnectionState) (string, bool) {
	uris := state.PeerCertificates[0].URIs
	if len(uris) != 1 {
		return "", false
	}
	u := uris[0]
	if u.Scheme != "spiffe" || u.Opaque != "" || u.User != nil ||
		u.RawPath != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return "", false
	}
	s := u.String()
	if !validSPIFFEID(s) {
		return "", false
	}
	return mtlsPrincipalPrefix + s, true
}

func validSPIFFEID(id string) bool {
	if len(id) > maxSPIFFEIDLen || !strings.HasPrefix(id, spiffeSchemePrefix) {
		return false
	}
	rest := id[len(spiffeSchemePrefix):]
	slash := strings.IndexByte(rest, '/')
	if slash <= 0 || slash > maxTrustDomainLen {
		return false
	}
	td, path := rest[:slash], rest[slash:]
	for i := 0; i < len(td); i++ {
		if !isTrustDomainByte(td[i]) {
			return false
		}
	}
	segStart := 1
	for i := 1; i <= len(path); i++ {
		if i == len(path) || path[i] == '/' {
			seg := path[segStart:i]
			if seg == "" || seg == "." || seg == ".." {
				return false
			}
			segStart = i + 1
			continue
		}
		if !isPathSegmentByte(path[i]) {
			return false
		}
	}
	return true
}

func isTrustDomainByte(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '-' || c == '_'
}

func isPathSegmentByte(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '-' || c == '_'
}

// refusalLog logs why the Authenticator refused a request, at most once per
// second per reason. The caller gets the same message for each reason.
type refusalLog struct {
	mu   sync.Mutex
	last map[string]time.Time
}

func (l *refusalLog) log(reason, remoteAddr string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	if now.Sub(l.last[reason]) < time.Second {
		return
	}
	if l.last == nil {
		l.last = map[string]time.Time{}
	}
	l.last[reason] = now
	if remoteAddr != "" {
		log.Printf("apiservice: refused caller %s: %s", remoteAddr, reason)
		return
	}
	log.Printf("apiservice: refused a caller: %s", reason)
}

// AuthenticatePortProxy is portproxy.Options.Authenticate: credential is the
// API credential the proxy found in r, empty when it found none.
func (a *Authenticator) AuthenticatePortProxy(r *http.Request, credential string) (string, error) {
	var authorization []string
	if credential != "" {
		authorization = []string{credential}
	}
	return a.authenticate(r.Context(), r.TLS, authorization, r.RemoteAddr)
}

// errCapabilityRefused is what a caller gets for any port capability that
// does not verify.
var errCapabilityRefused = status.Error(codes.Unauthenticated, "invalid port capability")

// CheckCapability is portproxy.Options.AuthenticateCapability. It dispatches
// on the version. A v1 capability is keyed with the static token and
// authenticates as "token:static", also on a server with named tokens
// (CA-49, CA-69); without a static token it is refused. A v2 capability is
// keyed with a key of -port-capability-key-file and authenticates as the
// principal it carries while the server can still authenticate that
// principal (CA-63, CA-64, CA-70); without the key file it is refused.
func (a *Authenticator) CheckCapability(capability, atespace, id string, port int) (string, error) {
	version, _, _ := strings.Cut(capability, ".")
	switch {
	case version == "v1" && a.token != nil:
		if err := a.token.CheckCapability(capability, atespace, id, port); err != nil {
			return "", err
		}
		return PrincipalStaticToken, nil
	case version == "v2" && a.capKeys != nil:
		principal, err := portproxy.VerifyCapabilityV2(a.capKeys.current(), capability, atespace, id, port, time.Now(), a.capabilityTokenBinding)
		if err != nil {
			if status.Code(err) == codes.Internal {
				return "", err
			}
			return "", errCapabilityRefused
		}
		return principal, nil
	}
	return "", errCapabilityRefused
}

// capabilityTokenBinding returns the token binding of principal for a v2
// capability, or an error when the server could not authenticate principal
// now (CA-70, decision CA-Z). "token:static" needs the static token and
// binds its current value, "token:<name>" needs that name in the named
// tokens and binds its current token (CA-71, CA-78), "mtls:" needs
// -tls-client-ca-file and a valid SPIFFE ID, and "oidc:<provider>:<sub>"
// needs that provider and a valid sub. Each other principal is refused.
func (a *Authenticator) capabilityTokenBinding(principal string) (string, error) {
	switch {
	case principal == PrincipalStaticToken:
		if a.token == nil {
			return "", errCapabilityRefused
		}
		want, err := a.token.expectedToken()
		if err != nil {
			log.Printf("apiservice: verifying port capability: %v", err)
			return "", errVerify
		}
		return portproxy.TokenBinding(want), nil
	case strings.HasPrefix(principal, tokenPrincipalPrefix):
		if a.named == nil {
			return "", errCapabilityRefused
		}
		digest, ok := a.named.digestOf(principal)
		if !ok {
			return "", errCapabilityRefused
		}
		return hex.EncodeToString(digest[:]), nil
	case strings.HasPrefix(principal, mtlsPrincipalPrefix):
		if a.clientCerts && validSPIFFEID(strings.TrimPrefix(principal, mtlsPrincipalPrefix)) {
			return "", nil
		}
	case strings.HasPrefix(principal, oidcPrincipalPrefix):
		if a.oidc != nil && a.oidc.canAuthenticate(principal) {
			return "", nil
		}
	}
	return "", errCapabilityRefused
}

// callerTokenBinding returns the token binding of a v2 port capability that
// the gRPC call of ctx mints for principal (CA-78): for a "token:" principal,
// portproxy.TokenBinding of the bearer token that authenticated the call,
// the first authorization value as in authenticate. It never reads the token
// file, so a concurrent reload cannot bind a caller of the old token to the
// new one. It is empty for every other principal.
func callerTokenBinding(ctx context.Context, principal string) (string, error) {
	if !strings.HasPrefix(principal, tokenPrincipalPrefix) {
		return "", nil
	}
	md, _ := metadata.FromIncomingContext(ctx)
	values := md.Get("authorization")
	if len(values) == 0 {
		return "", status.Error(codes.Internal, "internal error: the call has no bearer token")
	}
	bearer, ok := bearerToken(values[0])
	if !ok {
		return "", status.Error(codes.Internal, "internal error: the call has no bearer token")
	}
	return portproxy.TokenBinding(bearer), nil
}

// CheckForwardedAuthorization is portproxy.Options.CheckForwardedAuthorization.
// It refuses value, an Authorization credential the port proxy would forward
// to a daemon, when it is the static token, as "Bearer <token>" or bare, so
// that the token never reaches code in an environment (CA-13), and when it
// is a named token in either form (CA-49). The comparisons run in constant
// time. It also refuses a JWT whose iss and aud match an OIDC provider, read
// without a signature check (CA-35).
func (a *Authenticator) CheckForwardedAuthorization(value string) error {
	if a.token != nil {
		want, err := a.token.expectedToken()
		if err != nil {
			log.Printf("apiservice: verifying a forwarded Authorization: %v", err)
			return errVerify
		}
		bearer, _ := bearerToken(value)
		if subtle.ConstantTimeCompare([]byte(bearer), []byte(want)) == 1 ||
			subtle.ConstantTimeCompare([]byte(strings.TrimSpace(value)), []byte(want)) == 1 {
			return errUnauthenticated
		}
	}
	if a.named != nil {
		bearer, _ := bearerToken(value)
		_, isBearer := a.named.lookup(bearer)
		_, isBare := a.named.lookup(strings.TrimSpace(value))
		if isBearer || isBare {
			return errUnauthenticated
		}
	}
	if a.oidc != nil && a.oidc.isProviderToken(value) {
		return errUnauthenticated
	}
	return nil
}

// peerTLSAndAddr returns the TLS state and remote address of the gRPC call
// of ctx. grpc-go sets both for calls served through ServeHTTP too.
func peerTLSAndAddr(ctx context.Context) (*tls.ConnectionState, string) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return nil, ""
	}
	var addr string
	if p.Addr != nil {
		addr = p.Addr.String()
	}
	info, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok {
		return nil, addr
	}
	return &info.State, addr
}

// authenticateContext authenticates the gRPC call of ctx and returns ctx
// with its principal. The principal also goes on the server span as
// enduser.id (CA-37).
func (a *Authenticator) authenticateContext(ctx context.Context) (context.Context, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	tlsState, remoteAddr := peerTLSAndAddr(ctx)
	principal, err := a.authenticate(ctx, tlsState, md.Get("authorization"), remoteAddr)
	if err != nil {
		return nil, err
	}
	trace.SpanFromContext(ctx).SetAttributes(attrEnduserID.String(principal))
	return context.WithValue(ctx, principalKey{}, principal), nil
}

// UnaryInterceptor returns a gRPC UnaryServerInterceptor that authenticates
// each call and puts its principal in the handler's context.
func (a *Authenticator) UnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		ctx, err := a.authenticateContext(ctx)
		if err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
}

// StreamInterceptor returns a gRPC StreamServerInterceptor that
// authenticates each call and puts its principal in the handler's context.
func (a *Authenticator) StreamInterceptor() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		ctx, err := a.authenticateContext(ss.Context())
		if err != nil {
			return err
		}
		return handler(srv, &principalStream{ServerStream: ss, ctx: ctx})
	}
}

// principalStream is a ServerStream whose context carries the principal.
type principalStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *principalStream) Context() context.Context { return s.ctx }

// WrapHTTP wraps next with HTTP middleware that authenticates each request
// with its Authorization header and puts its principal in the request's
// context. A refused request gets 401.
func (a *Authenticator) WrapHTTP(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		principal, err := a.authenticate(r.Context(), r.TLS, r.Header.Values("Authorization"), r.RemoteAddr)
		if err != nil {
			if status.Code(err) == codes.Internal {
				http.Error(w, "internal error", http.StatusInternalServerError)
				return
			}
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, "missing or invalid bearer token", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), principalKey{}, principal)))
	})
}
