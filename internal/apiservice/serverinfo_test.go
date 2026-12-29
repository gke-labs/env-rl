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
	"slices"
	"testing"

	"github.com/agent-substrate/env/internal/envstore"
	"github.com/agent-substrate/env/internal/snapstore"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
)

func TestGetServerInfoFeaturesFollowConfig(t *testing.T) {
	cases := []struct {
		name      string
		info      ServerInfo
		store     *envstore.Store
		snapStore *snapstore.Store
		want      []string
	}{
		{"defaults", ServerInfo{}, nil, nil, []string{FeatureRootfsImage, FeaturePTY, FeatureSuspendMode, FeatureImageStatus, FeaturePlacementDomains, FeatureWarmImage, FeatureEgressPolicy, FeatureEgressPolicyWait, FeatureForkEnvironment, FeatureSnapshots, FeatureFileSHA256}},
		{"port proxy", ServerInfo{PortProxy: true}, nil, nil, []string{FeatureRootfsImage, FeaturePTY, FeatureSuspendMode, FeatureImageStatus, FeaturePlacementDomains, FeatureWarmImage, FeatureEgressPolicy, FeatureEgressPolicyWait, FeatureForkEnvironment, FeatureSnapshots, FeatureFileSHA256, FeaturePortProxy}},
		{"store on", ServerInfo{}, &envstore.Store{}, nil, []string{FeatureRootfsImage, FeaturePTY, FeatureSuspendMode, FeatureImageStatus, FeaturePlacementDomains, FeatureWarmImage, FeatureEgressPolicy, FeatureEgressPolicyWait, FeatureForkEnvironment, FeatureSnapshots, FeatureFileSHA256, FeatureTimeToLive, FeatureLabels}},
		{"both stores on", ServerInfo{}, &envstore.Store{}, &snapstore.Store{}, []string{FeatureRootfsImage, FeaturePTY, FeatureSuspendMode, FeatureImageStatus, FeaturePlacementDomains, FeatureWarmImage, FeatureEgressPolicy, FeatureEgressPolicyWait, FeatureForkEnvironment, FeatureSnapshots, FeatureFileSHA256, FeatureTimeToLive, FeatureLabels, FeatureSnapshotPolicy}},
	}
	for _, tc := range cases {
		s := New(nil, "", "")
		s.Info = tc.info
		s.Store = tc.store
		s.SnapshotStore = tc.snapStore
		resp, err := s.GetServerInfo(context.Background(), &ateenvv1alpha.GetServerInfoRequest{})
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if !slices.Equal(resp.GetFeatures(), tc.want) {
			t.Errorf("%s: features = %v, want %v", tc.name, resp.GetFeatures(), tc.want)
		}
		if resp.GetServer() != ServerName {
			t.Errorf("%s: server = %q, want %q", tc.name, resp.GetServer(), ServerName)
		}
		if resp.GetSubstrateVersion() == "" {
			t.Errorf("%s: substrate_version is empty, want a version or \"unknown\"", tc.name)
		}
	}
}

// TestEG25ServerInfoListsDefaultEgressPolicy checks EG-25: GetServerInfo
// lists the feature default_egress_policy when the server has a default, also
// one with no rules, and does not list it otherwise.
func TestEG25ServerInfoListsDefaultEgressPolicy(t *testing.T) {
	for name, tc := range map[string]struct {
		policy *ateenvv1alpha.EgressPolicy
		want   bool
	}{
		"no default":              {nil, false},
		"a default":               {&ateenvv1alpha.EgressPolicy{Rules: []*ateenvv1alpha.EgressRule{{Protocol: &ateenvv1alpha.EgressRule_Https{Https: &ateenvv1alpha.HttpsRule{Hostnames: []string{"pypi.org"}}}}}}, true},
		"a default with no rules": {&ateenvv1alpha.EgressPolicy{}, true},
	} {
		s := New(nil, "", "")
		s.DefaultEgressPolicy = tc.policy
		resp, err := s.GetServerInfo(context.Background(), &ateenvv1alpha.GetServerInfoRequest{})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got := slices.Contains(resp.GetFeatures(), "default_egress_policy"); got != tc.want {
			t.Errorf("%s: features = %v, default_egress_policy listed = %v, want %v", name, resp.GetFeatures(), got, tc.want)
		}
	}
}

// TestEG14ServerInfoListsEgressPolicy checks EG-14: GetServerInfo lists the
// feature egress_policy, with or without the optional listeners and stores.
func TestEG14ServerInfoListsEgressPolicy(t *testing.T) {
	s := New(nil, "", "")
	resp, err := s.GetServerInfo(context.Background(), &ateenvv1alpha.GetServerInfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(resp.GetFeatures(), "egress_policy") {
		t.Errorf("features = %v, want egress_policy listed", resp.GetFeatures())
	}
}

func TestGetServerInfoVersion(t *testing.T) {
	s := New(nil, "", "")
	resp, err := s.GetServerInfo(context.Background(), &ateenvv1alpha.GetServerInfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetVersion() != "dev" {
		t.Errorf("version without Info.Version = %q, want \"dev\"", resp.GetVersion())
	}
	s.Info.Version = "v0.3.0"
	resp, _ = s.GetServerInfo(context.Background(), &ateenvv1alpha.GetServerInfoRequest{})
	if resp.GetVersion() != "v0.3.0" {
		t.Errorf("version = %q, want \"v0.3.0\"", resp.GetVersion())
	}
}

func TestSubstrateVersion(t *testing.T) {
	deps := func(mods ...*debug.Module) func() (*debug.BuildInfo, bool) {
		return func() (*debug.BuildInfo, bool) { return &debug.BuildInfo{Deps: mods}, true }
	}
	cases := []struct {
		name string
		read func() (*debug.BuildInfo, bool)
		want string
	}{
		{"pinned", deps(&debug.Module{Path: "go.ate.dev/substrate", Version: "v0.5.1-0.20261018212731-ddb46651d605"}), "v0.5.1-0.20261018212731-ddb46651d605"},
		{"replaced", deps(&debug.Module{Path: "go.ate.dev/substrate", Version: "v0.5.0", Replace: &debug.Module{Path: "../substrate", Version: "v0.6.0"}}), "v0.6.0"},
		{"local replace without version", deps(&debug.Module{Path: "go.ate.dev/substrate", Version: "v0.5.0", Replace: &debug.Module{Path: "../substrate"}}), "v0.5.0+replaced"},
		{"absent", deps(&debug.Module{Path: "google.golang.org/grpc", Version: "v1.84.0"}), "unknown"},
		{"no build info", func() (*debug.BuildInfo, bool) { return nil, false }, "unknown"},
	}
	for _, tc := range cases {
		if got := substrateVersion(tc.read); got != tc.want {
			t.Errorf("%s: substrateVersion = %q, want %q", tc.name, got, tc.want)
		}
	}
}

// TestEG43ServerInfoListsEgressPolicyWait checks EG-43: GetServerInfo lists
// the feature egress_policy_wait.
func TestEG43ServerInfoListsEgressPolicyWait(t *testing.T) {
	resp, err := New(nil, "", "").GetServerInfo(context.Background(), &ateenvv1alpha.GetServerInfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(resp.GetFeatures(), "egress_policy_wait") {
		t.Errorf("features = %v, want egress_policy_wait", resp.GetFeatures())
	}
}

// TestSN15ServerInfoAdvertisesSnapshots checks SN-15: GetServerInfo advertises
// "snapshots" with or without the environment store, and omits
// "snapshot_policy" when SnapshotStore is nil.
func TestSN15ServerInfoAdvertisesSnapshots(t *testing.T) {
	for name, store := range map[string]*envstore.Store{
		"store off": nil,
		"store on":  {},
	} {
		s := New(nil, "", "")
		s.Store = store
		resp, err := s.GetServerInfo(context.Background(), &ateenvv1alpha.GetServerInfoRequest{})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if !slices.Contains(resp.GetFeatures(), "snapshots") {
			t.Errorf("%s: features = %v, want snapshots listed", name, resp.GetFeatures())
		}
		if slices.Contains(resp.GetFeatures(), "snapshot_policy") {
			t.Errorf("%s: features = %v, snapshot_policy must not be listed without SnapshotStore", name, resp.GetFeatures())
		}
	}
}

// TestSN17ServerInfoSnapshotPolicy checks SN-17: GetServerInfo advertises
// "snapshot_policy" if and only if SnapshotStore is non-nil, regardless of
// Store or MaxSnapshotsPerAtespace.
func TestSN17ServerInfoSnapshotPolicy(t *testing.T) {
	cases := []struct {
		name         string
		store        *envstore.Store
		snapStore    *snapstore.Store
		maxSnapshots int
		want         bool
	}{
		{"both off", nil, nil, 0, false},
		{"quota only", nil, nil, 10, false},
		{"env store only", &envstore.Store{}, nil, 0, false},
		{"snapshot store only", nil, &snapstore.Store{}, 0, true},
		{"both on", &envstore.Store{}, &snapstore.Store{}, 0, true},
		{"both on with quota", &envstore.Store{}, &snapstore.Store{}, 5, true},
	}
	for _, tc := range cases {
		s := New(nil, "", "")
		s.Store = tc.store
		s.SnapshotStore = tc.snapStore
		s.MaxSnapshotsPerAtespace = tc.maxSnapshots
		resp, err := s.GetServerInfo(context.Background(), &ateenvv1alpha.GetServerInfoRequest{})
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if got := slices.Contains(resp.GetFeatures(), "snapshot_policy"); got != tc.want {
			t.Errorf("%s: features = %v, snapshot_policy = %v, want %v", tc.name, resp.GetFeatures(), got, tc.want)
		}
		if !slices.Contains(resp.GetFeatures(), "snapshots") {
			t.Errorf("%s: features = %v, want snapshots listed", tc.name, resp.GetFeatures())
		}
	}
}

// TestSH12GetServerInfoListsFileSHA256 checks SH-12: GetServerInfo advertises
// "file_sha256" with or without the environment store.
func TestSH12GetServerInfoListsFileSHA256(t *testing.T) {
	for name, store := range map[string]*envstore.Store{
		"store off": nil,
		"store on":  {},
	} {
		s := New(nil, "", "")
		s.Store = store
		resp, err := s.GetServerInfo(context.Background(), &ateenvv1alpha.GetServerInfoRequest{})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if !slices.Contains(resp.GetFeatures(), FeatureFileSHA256) {
			t.Errorf("%s: features = %v, want %q listed", name, resp.GetFeatures(), FeatureFileSHA256)
		}
	}
}
