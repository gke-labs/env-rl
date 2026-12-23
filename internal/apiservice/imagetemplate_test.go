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
	"strings"
	"testing"

	"github.com/agent-substrate/env/internal/ate"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/protobuf/proto"
)

const (
	testGuestImage  = "example.com/ate-env-guest@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	testRootfsImage = "docker.io/library/python@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
)

func modeABase() *ateapipb.ActorTemplate {
	return &ateapipb.ActorTemplate{
		Metadata:       &ateapipb.ResourceMetadata{Atespace: "ate-env", Name: "default-template", Uid: "u1", Version: 3},
		WorkerSelector: &ateapipb.Selector{MatchLabels: map[string]string{"workload": "default-env"}},
		Containers: []*ateapipb.Container{{
			Name:        "guest",
			Image:       testGuestImage,
			Command:     []string{"/ko-app/ate-env-guest", "-workspace", "/workspace"},
			Env:         []*ateapipb.EnvVar{{Name: "PORT", Value: "80"}},
			WakeupProbe: &ateapipb.WakeupProbe{HttpGet: &ateapipb.HttpGetAction{Path: "/readyz", Port: 80}},
		}},
		SnapshotConfig: &ateapipb.SnapshotConfig{StorageLocation: "gs://b/p/", PreferredFidelity: ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY},
		Resources:      &ateapipb.ResourceRequirements{Limits: &ateapipb.Resources{CpuMillicores: 2000, MemoryBytes: 4 << 30}},
		Status:         &ateapipb.ActorTemplateStatus{},
	}
}

// Substrate requires cpu and memory limits on every ActorTemplate, thus a
// derived template must carry the base's limits unchanged.
func TestDeriveImageTemplateKeepsResources(t *testing.T) {
	base := modeABase()
	got, err := DeriveImageTemplate(base, "default-template-0123456789ab", testRootfsImage)
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(got.GetResources(), base.GetResources()) {
		t.Errorf("derived resources = %v, want the base's %v", got.GetResources(), base.GetResources())
	}
}

func TestDeriveImageTemplateFromGuestImageBase(t *testing.T) {
	base := modeABase()
	before := proto.Clone(base).(*ateapipb.ActorTemplate)

	got, err := DeriveImageTemplate(base, "default-template-0123456789ab", testRootfsImage)
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(base, before) {
		t.Error("DeriveImageTemplate mutated the base template")
	}

	md := got.GetMetadata()
	if md.GetName() != "default-template-0123456789ab" || md.GetAtespace() != "ate-env" {
		t.Errorf("metadata = %v", md)
	}
	if md.GetUid() != "" || md.GetVersion() != 0 || got.GetStatus() != nil {
		t.Errorf("server-assigned fields were copied: uid=%q version=%d status=%v", md.GetUid(), md.GetVersion(), got.GetStatus())
	}

	c := got.GetContainers()[0]
	if c.GetImage() != testRootfsImage {
		t.Errorf("container image = %q, want the rootfs image", c.GetImage())
	}
	wantCmd := []string{"/ate/ko-app/ate-env-guest", "-workspace", "/workspace"}
	if strings.Join(c.GetCommand(), " ") != strings.Join(wantCmd, " ") {
		t.Errorf("command = %v, want %v", c.GetCommand(), wantCmd)
	}
	if len(got.GetVolumes()) != 1 || got.GetVolumes()[0].GetName() != GuestVolumeName ||
		got.GetVolumes()[0].GetImage().GetReference() != testGuestImage {
		t.Errorf("volumes = %v, want one image volume %q with the guest image", got.GetVolumes(), GuestVolumeName)
	}
	if len(c.GetVolumeMounts()) != 1 || c.GetVolumeMounts()[0].GetName() != GuestVolumeName ||
		c.GetVolumeMounts()[0].GetMountPath() != GuestMountPath {
		t.Errorf("volume mounts = %v, want %s at %s", c.GetVolumeMounts(), GuestVolumeName, GuestMountPath)
	}
	// Everything else carries over.
	if !proto.Equal(got.GetWorkerSelector(), base.GetWorkerSelector()) ||
		!proto.Equal(got.GetSnapshotConfig(), base.GetSnapshotConfig()) ||
		!proto.Equal(c.GetWakeupProbe(), base.GetContainers()[0].GetWakeupProbe()) ||
		len(c.GetEnv()) != 1 {
		t.Error("worker selector, snapshots, readyz or env did not carry over")
	}
	if ate.IsDerivedTemplate(base) {
		t.Error("base template reported as derived")
	}
	if gotBase, ok := ate.DerivedTemplateBase(got); !ok || gotBase != "default-template" || !ate.IsDerivedTemplate(got) {
		t.Errorf("DerivedTemplateBase(got) = (%q, %v), IsDerivedTemplate(got) = %v; want (\"default-template\", true), true",
			gotBase, ok, ate.IsDerivedTemplate(got))
	}
}

func TestDeriveImageTemplateFromInjectedBase(t *testing.T) {
	// A base that already mounts the guest: only the container image changes.
	base, err := DeriveImageTemplate(modeABase(), "py-base", "example.com/base@sha256:"+strings.Repeat("b", 64))
	if err != nil {
		t.Fatal(err)
	}
	got, err := DeriveImageTemplate(base, "py-base-0123456789ab", testRootfsImage)
	if err != nil {
		t.Fatal(err)
	}
	c := got.GetContainers()[0]
	if c.GetImage() != testRootfsImage {
		t.Errorf("image = %q", c.GetImage())
	}
	if c.GetCommand()[0] != "/ate/ko-app/ate-env-guest" {
		t.Errorf("command re-rooted twice: %v", c.GetCommand())
	}
	if len(got.GetVolumes()) != 1 || len(c.GetVolumeMounts()) != 1 {
		t.Errorf("guest volume duplicated: volumes=%d mounts=%d", len(got.GetVolumes()), len(c.GetVolumeMounts()))
	}
	if ate.IsDerivedTemplate(base) {
		t.Error("injected base with its own name reported as derived")
	}
	if gotBase, ok := ate.DerivedTemplateBase(got); !ok || gotBase != "py-base" || !ate.IsDerivedTemplate(got) {
		t.Errorf("DerivedTemplateBase(got) = (%q, %v), IsDerivedTemplate(got) = %v; want (\"py-base\", true), true",
			gotBase, ok, ate.IsDerivedTemplate(got))
	}
}

func TestDeriveImageTemplateDefaultsCommand(t *testing.T) {
	base := modeABase()
	base.Containers[0].Command = nil
	got, err := DeriveImageTemplate(base, "x", testRootfsImage)
	if err != nil {
		t.Fatal(err)
	}
	if cmd := got.GetContainers()[0].GetCommand(); len(cmd) != 1 || cmd[0] != "/ate/ko-app/ate-env-guest" {
		t.Errorf("command = %v", cmd)
	}
}

func TestDeriveImageTemplateRejects(t *testing.T) {
	if _, err := DeriveImageTemplate(modeABase(), "x", "python:3.12"); err == nil {
		t.Error("unpinned rootfs image accepted")
	}
	unpinnedGuest := modeABase()
	unpinnedGuest.Containers[0].Image = "example.com/ate-env-guest:latest"
	if _, err := DeriveImageTemplate(unpinnedGuest, "x", testRootfsImage); err == nil {
		t.Error("unpinned guest image accepted as an image volume")
	}
	if _, err := DeriveImageTemplate(&ateapipb.ActorTemplate{Metadata: &ateapipb.ResourceMetadata{Name: "empty"}}, "x", testRootfsImage); err == nil {
		t.Error("base without containers accepted")
	}
	if _, err := DeriveImageTemplate(modeABase(), "", testRootfsImage); err == nil {
		t.Error("empty name accepted")
	}
	for _, cmd := range [][]string{
		{"sh", "-c", "exec /ko-app/ate-env-guest"},
		{"/bin/sh", "-c", "exec /ko-app/ate-env-guest"},
		{"/opt/other/daemon"},
	} {
		wrapped := modeABase()
		wrapped.Containers[0].Command = cmd
		if _, err := DeriveImageTemplate(wrapped, "x", testRootfsImage); err == nil || !strings.Contains(err.Error(), "re-root") {
			t.Errorf("command %v must be rejected (only the guest binary is re-rooted), got %v", cmd, err)
		}
	}
}

func TestDeriveImageTemplateKeepsRuntimeLayers(t *testing.T) {
	// A guest-image base that also carries a second runtime as an image
	// volume and starts it as a guest sidecar: the layer and the flags
	// survive derivation, and the guest volume is still added.
	layerImage := "example.com/execd@sha256:" + strings.Repeat("c", 64)
	base := modeABase()
	base.Volumes = []*ateapipb.Volume{{Name: "execd", Image: &ateapipb.ImageVolumeSource{Reference: layerImage}}}
	base.Containers[0].VolumeMounts = []*ateapipb.VolumeMount{{Name: "execd", MountPath: "/opt/opensandbox"}}
	base.Containers[0].Command = []string{"/ko-app/ate-env-guest", "-sidecar", "/opt/opensandbox/execd --port 44772", "-sidecar-readyz", "http://127.0.0.1:44772/ready"}

	got, err := DeriveImageTemplate(base, "x", testRootfsImage)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.GetVolumes()) != 2 || got.GetVolumes()[0].GetName() != "execd" || got.GetVolumes()[1].GetName() != GuestVolumeName {
		t.Errorf("volumes = %v, want the layer followed by the guest volume", got.GetVolumes())
	}
	c := got.GetContainers()[0]
	if len(c.GetVolumeMounts()) != 2 || c.GetVolumeMounts()[1].GetMountPath() != GuestMountPath {
		t.Errorf("mounts = %v", c.GetVolumeMounts())
	}
	want := "/ate/ko-app/ate-env-guest -sidecar /opt/opensandbox/execd --port 44772 -sidecar-readyz http://127.0.0.1:44772/ready"
	if got := strings.Join(c.GetCommand(), " "); got != want {
		t.Errorf("command = %q, want %q", got, want)
	}
	// Deriving again from the result (an already-injected base) changes only the image.
	again, err := DeriveImageTemplate(got, "y", "example.com/other@sha256:"+strings.Repeat("d", 64))
	if err != nil {
		t.Fatal(err)
	}
	if len(again.GetVolumes()) != 2 || strings.Join(again.GetContainers()[0].GetCommand(), " ") != want {
		t.Errorf("second derivation altered layers or command: %v", again)
	}
}

// A guest-as-image base that already uses the guest's volume name or mount
// path cannot take the guest volume: Substrate requires unique volume names
// and mounts that do not nest. Derive refuses it with the reason instead of
// returning a template Substrate rejects. (Found by TestPropDeriveComposes.)
func TestDeriveImageTemplateRefusesClashWithGuestSlot(t *testing.T) {
	for _, tc := range []struct {
		name   string
		volume string
		mount  string
		want   string
	}{
		{"volume named guest", GuestVolumeName, "/data", "not an image volume"},
		{"mount at the guest path", "data", GuestMountPath, "overlaps the guest mount"},
		{"mount under the guest path", "data", GuestMountPath + "/cache", "overlaps the guest mount"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := modeABase()
			base.Volumes = append(base.Volumes, &ateapipb.Volume{Name: tc.volume, DurableDir: &ateapipb.DurableDirVolumeSource{}})
			base.Containers[0].VolumeMounts = append(base.Containers[0].VolumeMounts, &ateapipb.VolumeMount{Name: tc.volume, MountPath: tc.mount})
			_, err := DeriveImageTemplate(base, "default-template-0123456789ab", testRootfsImage)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("DeriveImageTemplate: err = %v, want one containing %q", err, tc.want)
			}
		})
	}
}

// A base that already mounts the guest (the second base shape) carries its
// mounts and command over unchanged, so it must already have the guest alone
// at GuestMountPath and start it from there. Derive refuses one that does
// not, with the reason, as it does a guest-as-image base. (AE-4 in
// docs/plans/ate-env-api/acceptance-criteria.md.)
func TestDeriveImageTemplateRefusesInjectedBaseWithGuestNotAlone(t *testing.T) {
	data := func(path string) func(*ateapipb.ActorTemplate) {
		return func(base *ateapipb.ActorTemplate) {
			base.Volumes = append(base.Volumes, &ateapipb.Volume{Name: "data", DurableDir: &ateapipb.DurableDirVolumeSource{}})
			c := base.Containers[0]
			c.VolumeMounts = append(c.VolumeMounts, &ateapipb.VolumeMount{Name: "data", MountPath: path})
		}
	}
	for _, tc := range []struct {
		name   string
		mutate func(*ateapipb.ActorTemplate)
		want   string
	}{
		{"mount at the guest path", data(GuestMountPath), "overlaps the guest mount"},
		{"mount under the guest path", data(GuestMountPath + "/cache"), "overlaps the guest mount"},
		{"guest mounted elsewhere", func(base *ateapipb.ActorTemplate) {
			base.Containers[0].VolumeMounts[0].MountPath = "/opt/guest"
		}, "the guest must be mounted at"},
		{"guest also mounted elsewhere", func(base *ateapipb.ActorTemplate) {
			c := base.Containers[0]
			c.VolumeMounts = append(c.VolumeMounts, &ateapipb.VolumeMount{Name: GuestVolumeName, MountPath: "/opt/guest"})
		}, "the guest must be mounted at"},
		{"guest not mounted", func(base *ateapipb.ActorTemplate) {
			base.Containers[0].VolumeMounts = nil
		}, "mounted 0 times"},
		{"second volume named guest", func(base *ateapipb.ActorTemplate) {
			base.Volumes = append(base.Volumes, &ateapipb.Volume{Name: GuestVolumeName, DurableDir: &ateapipb.DurableDirVolumeSource{}})
		}, "volumes are named"},
		{"guest image not pinned", func(base *ateapipb.ActorTemplate) {
			base.Volumes[0].GetImage().Reference = "example.com/ate-env-guest:latest"
		}, "not pinned by digest"},
		// The command carries over, so it must start the guest from the
		// mount: the rootfs image has no /ko-app/ate-env-guest, and with no
		// command its own entrypoint runs.
		{"command outside the guest mount", func(base *ateapipb.ActorTemplate) {
			base.Containers[0].Command = []string{defaultGuestBinary, "-workspace", "/workspace"}
		}, "does not start the guest from its mount"},
		{"command leaves the guest mount through ..", func(base *ateapipb.ActorTemplate) {
			base.Containers[0].Command = []string{GuestMountPath + "/.." + defaultGuestBinary}
		}, "does not start the guest from its mount"},
		{"command is another binary under the guest mount", func(base *ateapipb.ActorTemplate) {
			base.Containers[0].Command = []string{GuestMountPath + "/bin/sh", "-c", "exec " + GuestMountPath + defaultGuestBinary}
		}, "does not start the guest from its mount"},
		{"no command", func(base *ateapipb.ActorTemplate) {
			base.Containers[0].Command = nil
		}, "has no command"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A valid injected base: the guest image volume mounted at /ate.
			base, err := DeriveImageTemplate(modeABase(), "py-base", "example.com/base@sha256:"+strings.Repeat("b", 64))
			if err != nil {
				t.Fatal(err)
			}
			tc.mutate(base)
			_, err = DeriveImageTemplate(base, "py-base-0123456789ab", testRootfsImage)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("DeriveImageTemplate: err = %v, want one containing %q; base volumes = %v, mounts = %v",
					err, tc.want, base.GetVolumes(), base.GetContainers()[0].GetVolumeMounts())
			}
		})
	}
}
