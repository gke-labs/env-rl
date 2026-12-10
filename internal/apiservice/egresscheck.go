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
	"errors"
	"fmt"
	"net"
	"strings"

	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

// maxCheckHostnames bounds one CheckEnvironmentEgress request, as the
// guest's ResolveHosts does.
const maxCheckHostnames = 256

// CheckEnvironmentEgress resolves hostnames inside an environment with the
// guest's ResolveHosts (EG-33). It checks the request before it reads the
// actor or wakes the environment, so a bad request does not resume it, and
// answers an empty list without checking the actor status or waking (EG-34).
// For a non-empty list on a CRASHED or DELETING actor, it fails at once
// without calling guestSession (FailedPrecondition with the
// StartFailureCrashed trailer for CRASHED, NotFound for DELETING; WF-16).
func (s *Server) CheckEnvironmentEgress(ctx context.Context, req *ateenvv1alpha.CheckEnvironmentEgressRequest) (*ateenvv1alpha.CheckEnvironmentEgressResponse, error) {
	id := req.GetId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	atespace := req.GetAtespace()
	if atespace == "" {
		atespace = DefaultAtespace
	}
	setSpanEnvAttributes(ctx, atespace, id)
	hosts := req.GetHostnames()
	if err := checkResolveHostnames(hosts); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	// Read the actor so that an unknown environment is NotFound, also for an
	// empty list. The read does not wake it.
	actor, err := s.client.Get(ctx, atespace, id)
	if err != nil {
		return nil, toGRPCError(err)
	}
	setSpanActorAttributes(ctx, actor)
	if len(hosts) == 0 {
		return &ateenvv1alpha.CheckEnvironmentEgressResponse{}, nil
	}
	targetActor := atespace + "/" + id
	switch st := actor.GetStatus(); st.GetState() {
	case ateapipb.ActorState_ACTOR_STATE_CRASHED:
		if s.ReactiveWake && s.awakeEnvs != nil {
			s.awakeEnvs.Remove(targetActor)
		}
		return nil, s.crashedError(ctx, atespace, id, "crashed", st, nil)
	case ateapipb.ActorState_ACTOR_STATE_DELETING:
		if s.ReactiveWake && s.awakeEnvs != nil {
			s.awakeEnvs.Remove(targetActor)
		}
		return nil, status.Errorf(codes.NotFound, "environment %s/%s is being deleted", atespace, id)
	}

	guestReq := &ateenvv1alpha.ResolveHostsRequest{Hostnames: hosts}
	conn, outCtx, closeFn, fastPath, err := s.guestSession(ctx, atespace, id, false)
	if err != nil {
		return nil, err
	}
	resp, err := ateenvv1alpha.NewNetworkServiceClient(conn).ResolveHosts(outCtx, guestReq)
	closeFn()
	// ResolveHosts changes nothing, so a fast-path Unavailable replays it
	// after a wake, as GetProcess does.
	if s.evictOnGuestUnavailable(ctx, targetActor, err) && fastPath {
		if stateErr := s.fastPathUnavailableStateErr(ctx, atespace, id, err); stateErr != nil {
			return nil, stateErr
		}
		conn2, outCtx2, closeFn2, _, werr := s.guestSession(ctx, atespace, id, true)
		if werr != nil {
			return nil, werr
		}
		resp, err = ateenvv1alpha.NewNetworkServiceClient(conn2).ResolveHosts(outCtx2, guestReq)
		closeFn2()
		s.evictOnGuestUnavailable(ctx, targetActor, err)
	}
	// The guest's gRPC server answers Unimplemented for a service it does not
	// register. The router answers no Unimplemented of its own.
	if status.Code(err) == codes.Unimplemented {
		return nil, status.Errorf(codes.FailedPrecondition, "the guest of environment %s predates NetworkService and cannot resolve names: %v", targetActor, err)
	}
	if err != nil {
		return nil, err
	}
	return checkResponse(hosts, resp)
}

// checkResponse converts the guest's results to the API's message, and
// fails loudly on a result it does not know.
func checkResponse(hosts []string, resp *ateenvv1alpha.ResolveHostsResponse) (*ateenvv1alpha.CheckEnvironmentEgressResponse, error) {
	results := resp.GetResults()
	if len(results) != len(hosts) {
		return nil, status.Errorf(codes.Internal, "the guest returned %d results for %d hostnames", len(results), len(hosts))
	}
	out := &ateenvv1alpha.CheckEnvironmentEgressResponse{Results: make([]*ateenvv1alpha.EgressHostCheck, len(results))}
	for i, r := range results {
		c := &ateenvv1alpha.EgressHostCheck{Hostname: r.GetHostname()}
		switch v := r.GetResult().(type) {
		case *ateenvv1alpha.HostResolution_Addresses:
			c.Result = &ateenvv1alpha.EgressHostCheck_Addresses{Addresses: &ateenvv1alpha.EgressHostAddresses{Ips: append([]string(nil), v.Addresses.GetIps()...)}}
		case *ateenvv1alpha.HostResolution_Nxdomain:
			c.Result = &ateenvv1alpha.EgressHostCheck_Nxdomain{Nxdomain: &emptypb.Empty{}}
		case *ateenvv1alpha.HostResolution_NoRecords:
			c.Result = &ateenvv1alpha.EgressHostCheck_NoRecords{NoRecords: &emptypb.Empty{}}
		case *ateenvv1alpha.HostResolution_Error:
			c.Result = &ateenvv1alpha.EgressHostCheck_Error{Error: v.Error}
		default:
			return nil, status.Errorf(codes.Internal, "the guest returned no known result for hostnames[%d] %q", i, hosts[i])
		}
		out.Results[i] = c
	}
	return out, nil
}

// checkResolveHostnames applies the rule of the guest's ResolveHosts (in
// guest/network, which internal/ must not import): at most 256 names, each
// a DNS name with an optional trailing dot, not a wildcard or an IP literal,
// whose last label is not all digits.
func checkResolveHostnames(hosts []string) error {
	if len(hosts) > maxCheckHostnames {
		return fmt.Errorf("%d hostnames, more than %d", len(hosts), maxCheckHostnames)
	}
	for i, h := range hosts {
		if err := checkResolveHostname(h); err != nil {
			return fmt.Errorf("hostnames[%d]: %v", i, err)
		}
	}
	return nil
}

func checkResolveHostname(host string) error {
	h := strings.TrimSuffix(host, ".")
	switch {
	case h == "":
		return errors.New("empty hostname")
	case strings.Contains(h, "*"):
		return fmt.Errorf("%q is a wildcard", host)
	case net.ParseIP(h) != nil:
		return fmt.Errorf("%q is an IP literal", host)
	case len(h) > 253:
		return fmt.Errorf("%q is longer than 253 characters", host)
	}
	labels := strings.Split(h, ".")
	for _, l := range labels {
		if !validDNSLabel(l) {
			return fmt.Errorf("%q is not a DNS name", host)
		}
	}
	if strings.Trim(labels[len(labels)-1], "0123456789") == "" {
		return fmt.Errorf("%q is not a DNS name: its last label is all digits", host)
	}
	return nil
}

func validDNSLabel(l string) bool {
	if len(l) == 0 || len(l) > 63 || l[0] == '-' || l[len(l)-1] == '-' {
		return false
	}
	for i := 0; i < len(l); i++ {
		c := l[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-') {
			return false
		}
	}
	return true
}
