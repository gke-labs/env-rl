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
	"runtime/debug"

	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
)

// ServerName is the server implementation GetServerInfo reports. Another
// ate-env-api build that serves the same API under another name lets a client
// tell the two apart.
const ServerName = "sandboxenv-rl"

// Optional features GetServerInfo reports. A client checks for a name before
// it depends on the feature and ignores names it does not know. A name keeps
// its meaning once published, because clients and stored run records use it.
const (
	// FeatureRootfsImage: CreateEnvironment accepts rootfs_image.
	FeatureRootfsImage = "rootfs_image"
	// FeaturePTY: StartProcess accepts tty, and ResizeProcess is served.
	FeaturePTY = "pty"
	// FeatureSuspendMode: SuspendEnvironment accepts mode, so a caller can ask
	// for a local suspend (SUSPEND_MODE_LOCAL).
	FeatureSuspendMode = "suspend_mode"
	// FeaturePortProxy: the listener forwards HTTP to ports in environments.
	FeaturePortProxy = "port_proxy"
	// FeatureImageStatus: GetImageStatus and EnsureImageTemplate are served.
	FeatureImageStatus = "image_status"
	// FeaturePlacementDomains: ListPlacementDomains is served (whether it is
	// allowed depends on the access policy).
	FeaturePlacementDomains = "placement_domains"
	// FeatureWarmImage: WarmImage is served.
	FeatureWarmImage = "warm_image"
	// FeatureTimeToLive: the server runs with the environment store, thus
	// CreateEnvironment accepts time_to_live, SetEnvironmentTimeToLive is
	// served, and the server deletes an environment after its deadline.
	// Without the name, both are refused with FailedPrecondition.
	FeatureTimeToLive = "time_to_live"
	// FeatureLabels: the server runs with the environment store, thus
	// CreateEnvironment accepts labels, Environment reports them, and
	// ListEnvironments accepts label_selector. Without the name, setting labels
	// or a label_selector is refused with FailedPrecondition.
	FeatureLabels = "labels"
	// FeatureEgressPolicy: CreateEnvironment accepts egress_policy and
	// writes it as the actor's Substrate egress policy, and
	// SetEnvironmentEgressPolicy and GetEnvironmentEgressPolicy are served.
	FeatureEgressPolicy = "egress_policy"
	// FeatureEgressPolicyWait: SetEnvironmentEgressPolicy accepts
	// wait_for_enforcement, and waits for the access a change removes to be
	// enforced before it responds.
	FeatureEgressPolicyWait = "egress_policy_wait"
	// FeatureForkEnvironment: ForkEnvironment is served.
	FeatureForkEnvironment = "fork_environment"
	// FeatureSnapshots: CreateSnapshot, GetSnapshot, ListSnapshots, and
	// DeleteSnapshot are served, CreateEnvironment accepts source_snapshot, and
	// ForkEnvironment accepts source_snapshot and snapshot_id.
	FeatureSnapshots = "snapshots"
	// FeatureFileSHA256: ReadFile and WriteFile forward sha256 and
	// expected_sha256 fields (whether a response carries sha256 also depends on
	// the environment's guest binary).
	FeatureFileSHA256 = "file_sha256"
	// FeatureSnapshotPolicy: the server runs with the snapshot store, so
	// CreateSnapshot accepts labels and time_to_live, ListSnapshots accepts
	// label_selector, ForkEnvironment accepts snapshot_time_to_live,
	// SetSnapshotTimeToLive is served, and expired snapshots enter deferred
	// deletion. Without the name, those policy operations are refused with
	// FailedPrecondition.
	FeatureSnapshotPolicy = "snapshot_policy"
	// FeatureDefaultEgressPolicy: the server runs with a default egress
	// policy, thus CreateEnvironment without egress_policy and ForkEnvironment
	// with source_snapshot write that policy. Without the name, such an
	// environment gets no policy, and
	// Substrate denies all its egress.
	FeatureDefaultEgressPolicy = "default_egress_policy"
	// FeaturePortCapabilityMint: the server runs with
	// -port-capability-key-file, thus MintPortCapability is served. It
	// stays listed while the file holds no key, and the RPC then answers
	// FailedPrecondition.
	FeaturePortCapabilityMint = "port_capability_mint"
)

const substrateModule = "go.ate.dev/substrate"

// ServerInfo is what the binary tells the Server about its build and
// configuration, for GetServerInfo.
type ServerInfo struct {
	// Version is the build version of the binary; empty reports "dev".
	Version string
	// PortProxy is true when the listener serves the port proxy.
	PortProxy bool
}

// GetServerInfo reports the server implementation, its version, the Substrate
// module it was built against and its optional features.
func (s *Server) GetServerInfo(ctx context.Context, req *ateenvv1alpha.GetServerInfoRequest) (*ateenvv1alpha.GetServerInfoResponse, error) {
	version := s.Info.Version
	if version == "" {
		version = "dev"
	}
	return &ateenvv1alpha.GetServerInfoResponse{
		Server:           ServerName,
		Version:          version,
		SubstrateVersion: substrateVersion(debug.ReadBuildInfo),
		Features:         s.features(),
	}, nil
}

// features lists the optional features this server serves, in a fixed order.
func (s *Server) features() []string {
	f := []string{FeatureRootfsImage, FeaturePTY, FeatureSuspendMode, FeatureImageStatus, FeaturePlacementDomains, FeatureWarmImage, FeatureEgressPolicy, FeatureEgressPolicyWait, FeatureForkEnvironment, FeatureSnapshots, FeatureFileSHA256}
	if s.Info.PortProxy {
		f = append(f, FeaturePortProxy)
	}
	if s.Store != nil {
		f = append(f, FeatureTimeToLive, FeatureLabels)
	}
	if s.SnapshotStore != nil {
		f = append(f, FeatureSnapshotPolicy)
	}
	if s.DefaultEgressPolicy != nil {
		f = append(f, FeatureDefaultEgressPolicy)
	}
	if s.PortCapabilityKeys != nil {
		f = append(f, FeaturePortCapabilityMint)
	}
	return f
}

// substrateVersion returns the version of the Substrate module in the binary's
// build information, or "unknown". This is the module the binary was built
// against, not the version of the control plane it talks to. A replacement
// with a version reports that version; a local replacement without one
// reports the go.mod version with "+replaced", because the binary does not
// contain that version.
func substrateVersion(read func() (*debug.BuildInfo, bool)) string {
	bi, ok := read()
	if !ok {
		return "unknown"
	}
	for _, dep := range bi.Deps {
		if dep.Path != substrateModule {
			continue
		}
		if dep.Replace != nil {
			if dep.Replace.Version != "" {
				return dep.Replace.Version
			}
			if dep.Version != "" {
				return dep.Version + "+replaced"
			}
			return "unknown+replaced"
		}
		if dep.Version != "" {
			return dep.Version
		}
	}
	return "unknown"
}
