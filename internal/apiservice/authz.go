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
	"encoding/json"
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

	"github.com/gke-labs/env-rl/internal/ate"
	"github.com/gke-labs/env-rl/internal/portproxy"
	ateenvv1alpha "github.com/gke-labs/env-rl/proto/ateenv/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/yaml"
)

// oidcPrincipalPrefix starts the principal of an OIDC token
// (docs/plans/caller-auth/authentication.md).
const oidcPrincipalPrefix = "oidc:"

// authzPolicyFile is the YAML (or JSON) of -authz-policy-file.
type authzPolicyFile struct {
	Bindings []authzBindingFile `json:"bindings"`
}

type authzBindingFile struct {
	Members   []string `json:"members"`
	Atespaces []string `json:"atespaces"`
}

// authzPolicy is a validated policy: a principal may act in an atespace
// when one binding lists both.
type authzPolicy struct {
	bindings []authzBinding
}

type authzBinding struct {
	exact     map[string]bool // members matched exactly
	prefixes  []string        // members that end in "*", without it
	any       bool            // atespaces holds "*"
	atespaces map[string]bool
}

// parseAuthzPolicy parses and validates a policy file (CA-7). Unknown
// fields, a member that is not token:static, token:<name>, anonymous or a
// non-empty mtls: or oidc: body, a "*" that is not last or follows no ":" or "/" of
// the body, an atespace that is neither a DNS label nor "*", an empty list
// and a file with no bindings are errors.
func parseAuthzPolicy(data []byte) (*authzPolicy, error) {
	if err := checkSingleYAMLDoc(data); err != nil {
		return nil, err
	}
	if err := checkExactAuthzKeys(data); err != nil {
		return nil, err
	}
	var f authzPolicyFile
	if err := yaml.UnmarshalStrict(data, &f); err != nil {
		return nil, err
	}
	if len(f.Bindings) == 0 {
		return nil, errors.New("the policy has no bindings")
	}
	p := &authzPolicy{}
	for i, b := range f.Bindings {
		if len(b.Members) == 0 {
			return nil, fmt.Errorf("binding %d has no members", i)
		}
		if len(b.Atespaces) == 0 {
			return nil, fmt.Errorf("binding %d has no atespaces", i)
		}
		out := authzBinding{exact: map[string]bool{}, atespaces: map[string]bool{}}
		for _, m := range b.Members {
			prefix, isPrefix, err := parseAuthzMember(m)
			if err != nil {
				return nil, fmt.Errorf("binding %d: %w", i, err)
			}
			if isPrefix {
				out.prefixes = append(out.prefixes, prefix)
			} else {
				out.exact[m] = true
			}
		}
		for _, a := range b.Atespaces {
			switch {
			case a == "*":
				out.any = true
			case portproxy.IsDNSLabel(a):
				out.atespaces[a] = true
			default:
				return nil, fmt.Errorf("binding %d: atespace %q is not a DNS label or *", i, a)
			}
		}
		p.bindings = append(p.bindings, out)
	}
	return p, nil
}

// AuthzPolicy is a validated -authz-policy-file (CA-7).
type AuthzPolicy struct {
	inner *authzPolicy
}

// ParseAuthzPolicy parses and validates a -authz-policy-file (CA-7).
func ParseAuthzPolicy(data []byte) (*AuthzPolicy, error) {
	p, err := parseAuthzPolicy(data)
	if err != nil {
		return nil, err
	}
	return &AuthzPolicy{inner: p}, nil
}

// Names reports whether at least one binding in the policy names principal.
func (p *AuthzPolicy) Names(principal string) bool {
	if p == nil || p.inner == nil {
		return false
	}
	return p.inner.names(principal)
}

// checkSingleYAMLDoc reports an error when data holds more than one YAML
// document, because sigs.k8s.io/yaml reads only the first.
func checkSingleYAMLDoc(data []byte) error {
	trimmed := bytes.TrimPrefix(data, []byte("\xef\xbb\xbf"))
	r := k8syaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(trimmed)))
	if _, err := r.Read(); err != nil {
		if err == io.EOF {
			return nil
		}
		return err
	}
	for {
		extra, err := r.Read()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if j, err := yaml.YAMLToJSONStrict(extra); err != nil || string(bytes.TrimSpace(j)) != "null" {
			return errors.New("the file holds more than one YAML document")
		}
	}
}

// checkExactAuthzKeys rejects keys whose case differs from the schema,
// which encoding/json would otherwise match without case.
func checkExactAuthzKeys(data []byte) error {
	j, err := yaml.YAMLToJSONStrict(data)
	if err != nil {
		return err
	}
	var raw map[string]any
	if err := json.Unmarshal(j, &raw); err != nil {
		return nil // let yaml.UnmarshalStrict report the type error
	}
	for k := range raw {
		if k != "bindings" {
			return fmt.Errorf("unknown field %q", k)
		}
	}
	bindings, ok := raw["bindings"].([]any)
	if !ok {
		return nil
	}
	for _, item := range bindings {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		for k := range m {
			if k != "members" && k != "atespaces" {
				return fmt.Errorf("unknown field %q", k)
			}
		}
	}
	return nil
}

// parseAuthzMember checks one member. A member that ends in "*" matches
// each principal that starts with the rest, which ends in ":" or "/" after
// a non-empty mtls: or oidc: body. token:<name> names a named token and
// matches exactly (CA-48). An mtls: or oidc: member names at least one
// principal that mtlsPrincipal or the OIDC subject checks accept (CA-81).
func parseAuthzMember(m string) (prefix string, isPrefix bool, err error) {
	if m == PrincipalStaticToken || m == PrincipalAnonymous {
		return "", false, nil
	}
	if name, ok := strings.CutPrefix(m, tokenPrincipalPrefix); ok {
		if !portproxy.IsDNSLabel(name) {
			return "", false, fmt.Errorf("member %q must have the form token:<name> with a DNS label name", m)
		}
		return "", false, nil
	}
	var body string
	switch {
	case strings.HasPrefix(m, mtlsPrincipalPrefix):
		body = m[len(mtlsPrincipalPrefix):]
		if !strings.HasPrefix(body, spiffeSchemePrefix) {
			return "", false, fmt.Errorf("member %q must name a spiffe:// URI after mtls:", m)
		}
	case strings.HasPrefix(m, oidcPrincipalPrefix):
		body = m[len(oidcPrincipalPrefix):]
		colon := strings.IndexByte(body, ':')
		if colon <= 0 || colon == len(body)-1 {
			return "", false, fmt.Errorf("member %q must have the form oidc:<provider>:<sub>", m)
		}
	default:
		return "", false, fmt.Errorf("member %q is not token:static, token:<name>, anonymous, mtls:<id> or oidc:<provider>:<sub>", m)
	}
	if body == "" {
		return "", false, fmt.Errorf("member %q has an empty body", m)
	}
	star := strings.IndexByte(body, '*')
	if star >= 0 && (star != len(body)-1 || star == 0 || (body[star-1] != ':' && body[star-1] != '/')) {
		return "", false, fmt.Errorf("member %q: * must be the last character and follow a : or / of the body", m)
	}
	// The member must name a principal that an authenticator returns
	// (CA-81). For a prefix member, check the principal that replaces "*"
	// by one byte.
	named := body
	if star >= 0 {
		named = body[:star] + "x"
	}
	if strings.HasPrefix(m, mtlsPrincipalPrefix) {
		if !validSPIFFEID(named) {
			return "", false, fmt.Errorf("member %q must name a SPIFFE ID (CA-5), or end in / and * after its trust domain or a path segment", m)
		}
	} else if name, sub, _ := strings.Cut(named, ":"); !validOIDCProviderName(name) || !validOIDCSubject(sub) {
		return "", false, fmt.Errorf("member %q must have the form oidc:<provider>:<sub> with a valid provider name and subject", m)
	}
	if star < 0 {
		return "", false, nil
	}
	return m[:len(m)-1], true, nil
}

func (b *authzBinding) names(principal string) bool {
	if b.exact[principal] {
		return true
	}
	for _, p := range b.prefixes {
		if strings.HasPrefix(principal, p) {
			return true
		}
	}
	return false
}

// allows reports whether one binding pairs principal with atespace.
func (p *authzPolicy) allows(principal, atespace string) bool {
	for i := range p.bindings {
		b := &p.bindings[i]
		if (b.any || b.atespaces[atespace]) && b.names(principal) {
			return true
		}
	}
	return false
}

// names reports whether one binding names principal, in any atespace.
func (p *authzPolicy) names(principal string) bool {
	for i := range p.bindings {
		if p.bindings[i].names(principal) {
			return true
		}
	}
	return false
}

// Authorizer checks the principal of each request against the policy of
// -authz-policy-file. It checks the file's stat on each request and parses
// the file again when it changed: a valid file applies to the next request
// (CA-20), and a file that fails to read or to validate keeps the last
// valid policy and is logged once for that change (CA-40). A gRPC stream
// or port-proxy WebSocket that passed the check keeps running when the
// policy changes (CA-38, CA-39).
type Authorizer struct {
	path string
	logf func(format string, args ...any)

	mu     sync.Mutex
	policy *authzPolicy
	stat   os.FileInfo // the file's stat when policy was read
	bad    os.FileInfo // the stat of the last change that failed, logged
	badErr string      // the last open error, logged

	denialMu sync.Mutex
	denials  map[string]time.Time // last denial logged, by principal and atespace
	pruned   time.Time            // last prune of denials
}

// NewAuthorizer reads and validates the policy file at path. An error ends
// the process before it serves (CA-7). logf logs reload failures and
// denials.
func NewAuthorizer(path string, logf func(format string, args ...any)) (*Authorizer, error) {
	if logf == nil {
		logf = log.Printf
	}
	fi, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	p, err := readAuthzPolicy(path)
	if err != nil {
		return nil, err
	}
	return &Authorizer{path: path, logf: logf, policy: p, stat: fi}, nil
}

func readAuthzPolicy(path string) (*authzPolicy, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	p, err := parseAuthzPolicy(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return p, nil
}

// sameStat reports whether a and b are the stats of one unchanged file: the
// same file (a Kubernetes ConfigMap or Secret update swaps a symlink), the
// same modification time and the same size.
func sameStat(a, b os.FileInfo) bool {
	return a != nil && b != nil && os.SameFile(a, b) && a.ModTime().Equal(b.ModTime()) && a.Size() == b.Size()
}

// current returns the policy for the next request. A stat that matches
// the loaded or the last failed file returns at once. Otherwise, under the
// lock, the file is opened and its own stat decides, so that the stat and
// the content read belong to one file and concurrent requests log one
// failing change once. Like BearerAuth, an in-place rewrite that keeps the
// size and the modification time is missed; a ConfigMap update replaces
// the file, which the stat detects.
func (a *Authorizer) current() *authzPolicy {
	fi, statErr := os.Stat(a.path)
	a.mu.Lock()
	if statErr == nil && (sameStat(a.stat, fi) || sameStat(a.bad, fi)) {
		a.badErr = ""
		p := a.policy
		a.mu.Unlock()
		return p
	}
	p, logErr := a.reloadLocked()
	a.mu.Unlock()
	if logErr != nil {
		a.logf("apiservice: -authz-policy-file: %v; keeping the last valid policy", logErr)
	}
	return p
}

// reloadLocked reads the file again, under a.mu. It returns the policy for
// the next request and the error to log, nil when there is none or it was
// logged for this change already.
func (a *Authorizer) reloadLocked() (*authzPolicy, error) {
	f, err := os.Open(a.path)
	if err == nil {
		defer f.Close()
	}
	var fi os.FileInfo
	if err == nil {
		fi, err = f.Stat()
	}
	if err != nil {
		if msg := err.Error(); msg != a.badErr {
			a.badErr = msg
			return a.policy, err
		}
		return a.policy, nil
	}
	a.badErr = ""
	if sameStat(a.stat, fi) || sameStat(a.bad, fi) {
		return a.policy, nil
	}
	data, err := io.ReadAll(f)
	var p *authzPolicy
	if err == nil {
		p, err = parseAuthzPolicy(data)
	}
	if err != nil {
		a.bad = fi
		return a.policy, fmt.Errorf("%s: %w", a.path, err)
	}
	a.policy, a.stat, a.bad = p, fi, nil
	return p, nil
}

// authorize checks principal on atespace for method. An empty atespace
// asks only that one binding names principal (GetServerInfo, and
// ListPlacementDomains without a template or atespace).
func (a *Authorizer) authorize(principal, method, atespace string) error {
	p := a.current()
	if atespace == "" {
		if p.names(principal) {
			return nil
		}
		a.logDenial(principal, method, "")
		return status.Errorf(codes.PermissionDenied, "principal %q is in no binding of the authorization policy", principal)
	}
	if p.allows(principal, atespace) {
		return nil
	}
	a.logDenial(principal, method, atespace)
	return status.Errorf(codes.PermissionDenied, "principal %q may not use atespace %q", principal, atespace)
}

// maxDenialKeys bounds the denial log's map. When it is full, entries
// older than the one-second window are dropped, at most once per second;
// while it stays full, new keys are not logged.
const maxDenialKeys = 1024

// logDenial logs a denial at most once per second per principal and
// atespace, and logs outside its lock.
func (a *Authorizer) logDenial(principal, method, atespace string) {
	key := principal + "\x00" + atespace
	now := time.Now()
	a.denialMu.Lock()
	last, seen := a.denials[key]
	if seen && now.Sub(last) < time.Second {
		a.denialMu.Unlock()
		return
	}
	if a.denials == nil {
		a.denials = map[string]time.Time{}
	}
	if !seen && len(a.denials) >= maxDenialKeys {
		if now.Sub(a.pruned) < time.Second {
			a.denialMu.Unlock()
			return
		}
		for k, t := range a.denials {
			if now.Sub(t) >= time.Second {
				delete(a.denials, k)
			}
		}
		a.pruned = now
		if len(a.denials) >= maxDenialKeys {
			a.denialMu.Unlock()
			return
		}
	}
	a.denials[key] = now
	a.denialMu.Unlock()
	a.logf("apiservice: denied principal %q on %s in atespace %q", principal, method, atespace)
}

// authzRule returns the atespace that a method acts in, computed by the
// handler's own resolver. request is set for EnvironmentService methods and
// reads the request message; it returns "" when the method needs only a
// principal that one binding names. guest marks ProcessService and
// FileSystemService methods, whose atespace and environment id come from
// metadata (envFromContext).
type authzRule struct {
	request func(req any) (string, error)
	guest   bool
}

// requestAtespace is the rule of a method that acts in the request's
// atespace, or DefaultAtespace when it is empty.
func requestAtespace[R interface{ GetAtespace() string }]() authzRule {
	return authzRule{request: func(req any) (string, error) {
		r, ok := req.(R)
		if !ok {
			return "", errAuthzRequestType
		}
		if a := r.GetAtespace(); a != "" {
			return a, nil
		}
		return DefaultAtespace, nil
	}}
}

type templateRequest interface {
	GetTemplate() *ateenvv1alpha.Template
	GetAtespace() string
}

// templateAtespace is the rule of a method that resolves its atespace with
// templateDefaults.
func templateAtespace[R templateRequest]() authzRule {
	return authzRule{request: func(req any) (string, error) {
		r, ok := req.(R)
		if !ok {
			return "", errAuthzRequestType
		}
		_, a := templateDefaults(r.GetTemplate(), r.GetAtespace())
		return a, nil
	}}
}

// errAuthzRequestType means the rule of a method does not match its
// request type: a bug in authzRules, which denies the call.
var errAuthzRequestType = status.Error(codes.Internal, "internal error")

var (
	guestRule = authzRule{guest: true}

	// placementRule: templateDefaults with a template or atespace, else a
	// principal that one binding names (CA-30).
	placementRule = authzRule{request: func(req any) (string, error) {
		r, ok := req.(*ateenvv1alpha.ListPlacementDomainsRequest)
		if !ok {
			return "", errAuthzRequestType
		}
		if r.GetTemplate() == nil && r.GetAtespace() == "" {
			return "", nil
		}
		_, a := templateDefaults(r.GetTemplate(), r.GetAtespace())
		return a, nil
	}}

	// serverWideRule: no atespace, a principal that one binding names.
	serverWideRule = authzRule{request: func(any) (string, error) { return "", nil }}
)

// authzRules maps each gRPC method that ate-env-api serves to its rule. A
// method without an entry is denied (CA-8), and
// TestCA8EveryMethodHasAuthzEntry fails when Register adds one.
var authzRules = map[string]authzRule{
	ateenvv1alpha.EnvironmentService_CreateEnvironment_FullMethodName:          templateAtespace[*ateenvv1alpha.CreateEnvironmentRequest](),
	ateenvv1alpha.EnvironmentService_GetEnvironment_FullMethodName:             requestAtespace[*ateenvv1alpha.GetEnvironmentRequest](),
	ateenvv1alpha.EnvironmentService_ListEnvironments_FullMethodName:           requestAtespace[*ateenvv1alpha.ListEnvironmentsRequest](),
	ateenvv1alpha.EnvironmentService_SuspendEnvironment_FullMethodName:         requestAtespace[*ateenvv1alpha.SuspendEnvironmentRequest](),
	ateenvv1alpha.EnvironmentService_DeleteEnvironment_FullMethodName:          requestAtespace[*ateenvv1alpha.DeleteEnvironmentRequest](),
	ateenvv1alpha.EnvironmentService_SetEnvironmentTimeToLive_FullMethodName:   requestAtespace[*ateenvv1alpha.SetEnvironmentTimeToLiveRequest](),
	ateenvv1alpha.EnvironmentService_ForkEnvironment_FullMethodName:            requestAtespace[*ateenvv1alpha.ForkEnvironmentRequest](),
	ateenvv1alpha.EnvironmentService_CreateSnapshot_FullMethodName:             requestAtespace[*ateenvv1alpha.CreateSnapshotRequest](),
	ateenvv1alpha.EnvironmentService_GetSnapshot_FullMethodName:                requestAtespace[*ateenvv1alpha.GetSnapshotRequest](),
	ateenvv1alpha.EnvironmentService_ListSnapshots_FullMethodName:              requestAtespace[*ateenvv1alpha.ListSnapshotsRequest](),
	ateenvv1alpha.EnvironmentService_DeleteSnapshot_FullMethodName:             requestAtespace[*ateenvv1alpha.DeleteSnapshotRequest](),
	ateenvv1alpha.EnvironmentService_SetSnapshotTimeToLive_FullMethodName:      requestAtespace[*ateenvv1alpha.SetSnapshotTimeToLiveRequest](),
	ateenvv1alpha.EnvironmentService_SetEnvironmentEgressPolicy_FullMethodName: requestAtespace[*ateenvv1alpha.SetEnvironmentEgressPolicyRequest](),
	ateenvv1alpha.EnvironmentService_GetEnvironmentEgressPolicy_FullMethodName: requestAtespace[*ateenvv1alpha.GetEnvironmentEgressPolicyRequest](),
	ateenvv1alpha.EnvironmentService_CheckEnvironmentEgress_FullMethodName:     requestAtespace[*ateenvv1alpha.CheckEnvironmentEgressRequest](),
	ateenvv1alpha.EnvironmentService_ProbeEnvironment_FullMethodName:           requestAtespace[*ateenvv1alpha.ProbeEnvironmentRequest](),
	ateenvv1alpha.EnvironmentService_GetServerInfo_FullMethodName:              serverWideRule,
	ateenvv1alpha.EnvironmentService_GetImageStatus_FullMethodName:             templateAtespace[*ateenvv1alpha.GetImageStatusRequest](),
	ateenvv1alpha.EnvironmentService_EnsureImageTemplate_FullMethodName:        templateAtespace[*ateenvv1alpha.EnsureImageTemplateRequest](),
	ateenvv1alpha.EnvironmentService_ListPlacementDomains_FullMethodName:       placementRule,
	ateenvv1alpha.EnvironmentService_WarmImage_FullMethodName:                  templateAtespace[*ateenvv1alpha.WarmImageRequest](),
	ateenvv1alpha.EnvironmentService_CheckImagePull_FullMethodName:             templateAtespace[*ateenvv1alpha.CheckImagePullRequest](),
	ateenvv1alpha.EnvironmentService_MintPortCapability_FullMethodName:         requestAtespace[*ateenvv1alpha.MintPortCapabilityRequest](),

	ateenvv1alpha.ProcessService_StartProcess_FullMethodName:        guestRule,
	ateenvv1alpha.ProcessService_GetProcess_FullMethodName:          guestRule,
	ateenvv1alpha.ProcessService_StreamProcessOutput_FullMethodName: guestRule,
	ateenvv1alpha.ProcessService_WriteProcessInput_FullMethodName:   guestRule,
	ateenvv1alpha.ProcessService_SignalProcess_FullMethodName:       guestRule,
	ateenvv1alpha.ProcessService_ResizeProcess_FullMethodName:       guestRule,
	ateenvv1alpha.FileSystemService_ReadFile_FullMethodName:         guestRule,
	ateenvv1alpha.FileSystemService_WriteFile_FullMethodName:        guestRule,
}

// Register registers the gRPC services of s on r: EnvironmentService,
// ProcessService and FileSystemService. authzRules has an entry for each of
// their methods (CA-8).
func (s *Server) Register(r grpc.ServiceRegistrar) {
	ateenvv1alpha.RegisterEnvironmentServiceServer(r, s)
	ateenvv1alpha.RegisterProcessServiceServer(r, s)
	ateenvv1alpha.RegisterFileSystemServiceServer(r, s)
}

// check authorizes the call of ctx to method. req is its request message,
// which a guest rule does not read. An atespace or a guest environment id that is not
// a DNS label gets InvalidArgument before the policy lookup (CA-31).
func (a *Authorizer) check(ctx context.Context, method string, rule authzRule, req any) error {
	principal, ok := PrincipalFromContext(ctx)
	if !ok {
		return status.Error(codes.Internal, "internal error: the call has no principal")
	}
	var atespace string
	if rule.guest {
		id, space, err := envFromContext(ctx)
		if err != nil {
			return err
		}
		if !portproxy.IsDNSLabel(id) {
			return status.Errorf(codes.InvalidArgument, "environment id %q is not a DNS label", id)
		}
		atespace = space
	} else {
		var err error
		if atespace, err = rule.request(req); err != nil {
			return err
		}
	}
	if atespace != "" && !portproxy.IsDNSLabel(atespace) {
		return status.Errorf(codes.InvalidArgument, "atespace %q is not a DNS label", atespace)
	}
	return a.authorize(principal, method, atespace)
}

// errNoAuthzRule denies a method that authzRules does not list (CA-8).
func errNoAuthzRule(method string) error {
	return status.Errorf(codes.PermissionDenied, "method %s has no authorization rule", method)
}

// UnaryInterceptor returns a gRPC UnaryServerInterceptor that authorizes
// each call before its handler runs (CA-28). It runs after the
// Authenticator's interceptor, which puts the principal in the context.
func (a *Authorizer) UnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		rule, ok := authzRules[info.FullMethod]
		if !ok {
			return nil, errNoAuthzRule(info.FullMethod)
		}
		if err := a.check(ctx, info.FullMethod, rule, req); err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
}

// StreamInterceptor returns a gRPC StreamServerInterceptor that authorizes
// each call. A guest method is checked before its handler starts. An
// EnvironmentService method (WarmImage) is checked on its first message,
// before RecvMsg hands it to the handler, which makes no call before that
// read. A stream that passed keeps running when the policy changes (CA-38).
func (a *Authorizer) StreamInterceptor() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		rule, ok := authzRules[info.FullMethod]
		if !ok {
			return errNoAuthzRule(info.FullMethod)
		}
		if rule.guest {
			if err := a.check(ss.Context(), info.FullMethod, rule, nil); err != nil {
				return err
			}
			return handler(srv, ss)
		}
		return handler(srv, &authzStream{ServerStream: ss, authz: a, method: info.FullMethod, rule: rule})
	}
}

// authzStream checks the first request message of a stream.
type authzStream struct {
	grpc.ServerStream
	authz   *Authorizer
	method  string
	rule    authzRule
	checked bool
}

func (s *authzStream) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	if s.checked {
		return nil
	}
	if err := s.authz.check(s.Context(), s.method, s.rule, m); err != nil {
		return err
	}
	s.checked = true
	return nil
}

// authorizeHTTP checks principal on atespace for an HTTP route (MCP or the
// port proxy). An unbound principal gets the denial text of
// docs/plans/caller-auth/authorization.md (CA-9, CA-10).
func (a *Authorizer) authorizeHTTP(principal, route, atespace string) error {
	if a.current().allows(principal, atespace) {
		return nil
	}
	a.logDenial(principal, route, atespace)
	return fmt.Errorf("principal %q may not use atespace %q", principal, atespace)
}

// mcpAtespace reads and validates the atespace query parameter of an MCP
// request (CA-9). An empty or absent value defaults to DefaultAtespace, as
// internal/mcp does. A malformed query, a repeated atespace parameter, or a
// value that is not a DNS label returns an error.
func mcpAtespace(r *http.Request) (string, error) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return "", fmt.Errorf("invalid query: %w", err)
	}
	vals := q["atespace"]
	if len(vals) > 1 {
		return "", errors.New("atespace appears more than once")
	}
	atespace := DefaultAtespace
	if len(vals) == 1 && vals[0] != "" {
		atespace = vals[0]
	}
	if !portproxy.IsDNSLabel(atespace) {
		return "", fmt.Errorf("atespace %q is not a DNS label", atespace)
	}
	return atespace, nil
}

// WrapMCP wraps the MCP handler next, inside Authenticator.WrapHTTP: with a
// policy, a path id or atespace query parameter that is not a DNS label
// (also after %2F unescaping) gets 400 before the policy lookup, and a
// principal not bound to the atespace (default ate-env) gets 403 before any
// guest dial (CA-9). On allow, it attaches the checked atespace to the
// request context with ate.WithAtespace.
func (a *Authorizer) WrapMCP(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		principal, ok := PrincipalFromContext(r.Context())
		if !ok {
			http.Error(w, "internal error: the request has no principal", http.StatusInternalServerError)
			return
		}
		id := r.PathValue("id")
		if !portproxy.IsDNSLabel(id) {
			http.Error(w, fmt.Sprintf("environment id %q is not a DNS label", id), http.StatusBadRequest)
			return
		}
		atespace, err := mcpAtespace(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := a.authorizeHTTP(principal, "MCP", atespace); err != nil {
			http.Error(w, err.Error(), http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r.WithContext(ate.WithAtespace(r.Context(), atespace)))
	})
}

// AuthorizePortProxy is portproxy.Options.Authorize: a principal not bound
// to atespace gets 403 before -port-proxy-atespaces, any wake or any dial
// (CA-10).
func (a *Authorizer) AuthorizePortProxy(principal, atespace string) error {
	if !portproxy.IsDNSLabel(atespace) {
		return fmt.Errorf("atespace %q is not a DNS label", atespace)
	}
	return a.authorizeHTTP(principal, "the port proxy", atespace)
}
