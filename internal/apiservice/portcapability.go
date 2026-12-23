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
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/agent-substrate/env/internal/portproxy"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"sigs.k8s.io/yaml"
)

// minPortCapabilitySecretLen is the shortest secret -port-capability-key-file
// accepts, in bytes (CA-65).
const minPortCapabilitySecretLen = 32

// PortCapabilityKeys holds the keys of -port-capability-key-file, which sign
// and verify v2 port capabilities (see portproxy.CapabilityV2). The first key
// signs and each key verifies (CA-66). Each use checks the file's stat and
// parses the file again when it changed. A change that fails to read or to
// validate keeps the last valid keys and is logged once (CA-67). An explicit
// empty list is valid and refuses every v2 capability.
type PortCapabilityKeys struct {
	path string
	logf func(format string, args ...any)

	mu      sync.Mutex
	keys    []portproxy.CapabilityKey
	stat    os.FileInfo // the stat of the last good read
	bad     os.FileInfo // the stat of the last read that failed to validate
	lastErr string      // the last error logged, cleared on a good read
}

// NewPortCapabilityKeysFromFile reads and checks path (CA-65). A file with
// an explicit empty list loads with a warning. logf gets the warning and
// the reload messages.
func NewPortCapabilityKeysFromFile(path string, logf func(format string, args ...any)) (*PortCapabilityKeys, error) {
	if logf == nil {
		logf = log.Printf
	}
	if path == "" {
		return nil, errors.New("apiservice: port capability key file path is required")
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
	keys, err := parsePortCapabilityKeys(b)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if len(keys) == 0 {
		logf("apiservice: -port-capability-key-file %s holds no key: every v2 port capability gets 401 until a key is added", path)
	}
	return &PortCapabilityKeys{path: path, logf: logf, keys: keys, stat: fi}, nil
}

type portCapabilityKeyFile struct {
	// Keys is a pointer so that a file without the field (or with
	// "keys: null") differs from an explicit empty list.
	Keys *[]portCapabilityKeyEntry `json:"keys"`
}

type portCapabilityKeyEntry struct {
	ID     string `json:"id"`
	Secret string `json:"secret"`
}

// parsePortCapabilityKeys checks a key file (CA-65). Errors name the key by
// its position and never a secret.
func parsePortCapabilityKeys(data []byte) ([]portproxy.CapabilityKey, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return nil, errors.New("the file is empty")
	}
	if err := checkSingleYAMLDoc(data); err != nil {
		return nil, err
	}
	if err := checkExactPortCapabilityKeys(data); err != nil {
		return nil, err
	}
	var f portCapabilityKeyFile
	if err := yaml.UnmarshalStrict(data, &f); err != nil {
		return nil, err
	}
	if f.Keys == nil {
		return nil, errors.New("the file has no keys field")
	}
	keys := make([]portproxy.CapabilityKey, 0, len(*f.Keys))
	ids := map[string]int{}
	for i, k := range *f.Keys {
		n := i + 1
		if !portproxy.ValidCapabilityKeyID(k.ID) {
			return nil, fmt.Errorf("key %d: the id is not 1 to 32 bytes of a-z, 0-9 and -", n)
		}
		if prev, ok := ids[k.ID]; ok {
			return nil, fmt.Errorf("key %d: the id repeats key %d", n, prev)
		}
		ids[k.ID] = n
		// The round trip refuses the line breaks that the decoder skips.
		secret, err := base64.StdEncoding.Strict().DecodeString(k.Secret)
		if err != nil || base64.StdEncoding.EncodeToString(secret) != k.Secret {
			return nil, fmt.Errorf("key %d: the secret is not standard base64 with padding", n)
		}
		if len(secret) < minPortCapabilitySecretLen {
			return nil, fmt.Errorf("key %d: the secret is shorter than %d bytes", n, minPortCapabilitySecretLen)
		}
		keys = append(keys, portproxy.CapabilityKey{ID: k.ID, Secret: secret})
	}
	return keys, nil
}

// checkExactPortCapabilityKeys rejects keys whose case differs from the
// schema, which encoding/json would otherwise match without case.
func checkExactPortCapabilityKeys(data []byte) error {
	j, err := yaml.YAMLToJSONStrict(data)
	if err != nil {
		return err
	}
	var raw map[string]any
	if err := json.Unmarshal(j, &raw); err != nil {
		return nil // let yaml.UnmarshalStrict report the type error
	}
	for k := range raw {
		// The name stays out of the error: a secret pasted at top level can
		// become a key name.
		if k != "keys" {
			return errors.New("an unknown field")
		}
	}
	keys, _ := raw["keys"].([]any)
	for i, item := range keys {
		m, _ := item.(map[string]any)
		for k := range m {
			// The name stays out of the error: a mistyped entry can make a
			// secret the name.
			if k != "id" && k != "secret" {
				return fmt.Errorf("key %d: an unknown field", i+1)
			}
		}
	}
	return nil
}

// current returns the keys for the next check, parsing the file again when
// its stat changed (CA-67), as NamedTokens.current does. A missing file
// keeps the last keys: a Secret update swaps the file and never removes it.
func (k *PortCapabilityKeys) current() []portproxy.CapabilityKey {
	k.mu.Lock()
	defer k.mu.Unlock()
	fi, err := os.Stat(k.path)
	if err != nil {
		k.logReloadErr(err)
		return k.keys
	}
	if sameStat(k.stat, fi) {
		k.bad, k.lastErr = nil, ""
		return k.keys
	}
	if sameStat(k.bad, fi) {
		return k.keys
	}
	f, err := os.Open(k.path)
	if err != nil {
		k.logReloadErr(err)
		return k.keys
	}
	defer f.Close()
	if fi, err = f.Stat(); err != nil {
		k.logReloadErr(err)
		return k.keys
	}
	if sameStat(k.stat, fi) {
		k.bad, k.lastErr = nil, ""
		return k.keys
	}
	if sameStat(k.bad, fi) {
		return k.keys
	}
	b, err := io.ReadAll(f)
	if err != nil {
		k.logReloadErr(err)
		return k.keys
	}
	keys, err := parsePortCapabilityKeys(b)
	if err != nil {
		// Each new stat is one change, logged once also when its error
		// repeats the last one.
		k.bad, k.lastErr = fi, ""
		k.logReloadErr(fmt.Errorf("%s: %w", k.path, err))
		return k.keys
	}
	k.keys, k.stat, k.bad, k.lastErr = keys, fi, nil, ""
	k.logf("apiservice: -port-capability-key-file: loaded %d keys", len(keys))
	return k.keys
}

func (k *PortCapabilityKeys) logReloadErr(err error) {
	if msg := err.Error(); msg != k.lastErr {
		k.lastErr = msg
		k.logf("apiservice: -port-capability-key-file: %v; keeping the last %d keys", err, len(k.keys))
	}
}

// Sign returns a v2 capability for principal and its token binding, for the
// environment port atespace/id:port, that expires at expiry, signed with the
// first key of the file (CA-66). It fails when the file holds no key.
func (k *PortCapabilityKeys) Sign(principal, tokenBinding, atespace, id string, port int, expiry time.Time) (string, error) {
	keys := k.current()
	if len(keys) == 0 {
		return "", fmt.Errorf("-port-capability-key-file %s holds no key", k.path)
	}
	return portproxy.CapabilityV2(keys[0], principal, tokenBinding, atespace, id, port, expiry), nil
}

// Bounds of MintPortCapabilityRequest.time_to_live and of the principal of a
// minted capability (CA-60, CA-62).
const (
	defaultPortCapabilityTTL = time.Hour
	minPortCapabilityTTL     = time.Minute
	// maxPortCapabilityTTL is seven days less five minutes: the margin keeps
	// a replica whose clock runs behind from refusing a fresh capability.
	maxPortCapabilityTTL = portproxy.MaxCapabilityTTL - 5*time.Minute
	// maxPortCapabilityPrincipalLen bounds the URL user info.
	maxPortCapabilityPrincipalLen = 1024
)

// MintPortCapability returns a v2 port capability for one environment port,
// bound to the caller's principal and, for a "token:" principal, to the
// bearer token of the call (CA-60, CA-78). The interceptor checks the policy
// on the request's atespace first (CA-61). The handler makes no control-plane
// and no router call, and does not check that the environment exists
// (decision CA-V). It never logs the capability (CA-77).
func (s *Server) MintPortCapability(ctx context.Context, req *ateenvv1alpha.MintPortCapabilityRequest) (*ateenvv1alpha.MintPortCapabilityResponse, error) {
	atespace := req.GetAtespace()
	if atespace == "" {
		atespace = DefaultAtespace
	}
	id := req.GetId()
	if !portproxy.IsDNSLabel(id) {
		return nil, status.Errorf(codes.InvalidArgument, "environment id %q is not a DNS label", id)
	}
	if !portproxy.IsDNSLabel(atespace) {
		return nil, status.Errorf(codes.InvalidArgument, "atespace %q is not a DNS label", atespace)
	}
	port := req.GetPort()
	if port < 1 || port > 65535 {
		return nil, status.Errorf(codes.InvalidArgument, "port %d is not in 1 to 65535", port)
	}
	ttl, err := portCapabilityTTL(req.GetTimeToLive())
	if err != nil {
		return nil, err
	}
	setSpanEnvAttributes(ctx, atespace, id)
	if s.PortCapabilityKeys == nil {
		return nil, status.Error(codes.FailedPrecondition, "MintPortCapability needs -port-capability-key-file")
	}
	if !s.Info.PortProxy {
		return nil, status.Error(codes.FailedPrecondition, "the port proxy is off: -atenet-connect is empty")
	}
	if len(s.PortProxyAtespaces) > 0 && !slices.Contains(s.PortProxyAtespaces, atespace) {
		return nil, status.Errorf(codes.FailedPrecondition, "atespace %q is not in -port-proxy-atespaces", atespace)
	}
	principal, ok := PrincipalFromContext(ctx)
	if !ok {
		return nil, status.Error(codes.Internal, "internal error: the call has no principal")
	}
	if len(principal) > maxPortCapabilityPrincipalLen {
		return nil, status.Errorf(codes.FailedPrecondition, "the caller's principal is longer than %d bytes", maxPortCapabilityPrincipalLen)
	}
	binding, err := callerTokenBinding(ctx, principal)
	if err != nil {
		return nil, err
	}
	expiry := time.Unix(time.Now().Unix(), 0).Add(ttl)
	capability, err := s.PortCapabilityKeys.Sign(principal, binding, atespace, id, int(port), expiry)
	if err != nil {
		// Sign fails only when the file holds no key (CA-67).
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	return &ateenvv1alpha.MintPortCapabilityResponse{
		Capability: capability,
		ExpireTime: timestamppb.New(expiry),
	}, nil
}

// portCapabilityTTL returns the lifetime that time_to_live asks for: one hour
// when unset or zero, else whole seconds from 60 to 604500 (CA-62). Any other
// value is InvalidArgument, so no TTL is rounded in silence.
func portCapabilityTTL(d *durationpb.Duration) (time.Duration, error) {
	if d.GetSeconds() == 0 && d.GetNanos() == 0 {
		return defaultPortCapabilityTTL, nil
	}
	if err := d.CheckValid(); err != nil {
		return 0, status.Errorf(codes.InvalidArgument, "time_to_live: %v", err)
	}
	if d.GetNanos() != 0 {
		return 0, status.Error(codes.InvalidArgument, "time_to_live must be whole seconds")
	}
	ttl := d.AsDuration()
	if ttl < minPortCapabilityTTL || ttl > maxPortCapabilityTTL {
		return 0, status.Errorf(codes.InvalidArgument, "time_to_live %v is not in %v to %v", ttl, minPortCapabilityTTL, maxPortCapabilityTTL)
	}
	return ttl, nil
}
