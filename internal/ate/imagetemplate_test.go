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

package ate

import (
	"strings"
	"testing"

	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	testGuestImage   = "example.com/ate-env-guest@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	testRootfsDigest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	testRootfsImage  = "docker.io/library/python@sha256:" + testRootfsDigest
	testOtherImage   = "docker.io/library/alpine@sha256:fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"
)

func TestImageDigestAndTemplateName(t *testing.T) {
	digest, err := ImageDigest("docker.io/library/python:3.12@sha256:" + testRootfsDigest)
	if err != nil || digest != testRootfsDigest {
		t.Fatalf("ImageDigest = %q, %v; want %q, nil", digest, err, testRootfsDigest)
	}
	name, err := ImageTemplateName("default-template", testRootfsImage)
	if err != nil {
		t.Fatal(err)
	}
	if name != "default-template-0123456789ab" {
		t.Errorf("name = %q", name)
	}
	for _, bad := range []string{
		"python:3.12",
		"python@sha256:abc",
		"python@sha256:0123456789ab",
		"python@sha256:" + strings.Repeat("a", 63),
		"python@sha256:" + strings.Repeat("a", 65),
		"python@sha256:" + strings.ToUpper(testRootfsDigest),
		"python@sha256:" + testRootfsDigest[:63] + "g",
		"python@sha256:" + testRootfsDigest + "/extra",
		testRootfsImage + "\n",
		"python@sha384:" + strings.Repeat("a", 96),
		"python@sha512:" + strings.Repeat("a", 128),
		"",
	} {
		if _, err := ImageDigest(bad); err == nil || !strings.Contains(err.Error(), "not pinned by digest") {
			t.Errorf("ImageDigest(%q) err = %v, want not-pinned error", bad, err)
		}
		if _, err := ImageTemplateName("base", bad); err == nil {
			t.Errorf("ImageTemplateName(%q) accepted an unpinned reference", bad)
		}
	}
	// The derived name must stay a valid resource name.
	if _, err := ImageTemplateName(strings.Repeat("b", 51), testRootfsImage); err == nil || !strings.Contains(err.Error(), "64 characters") {
		t.Errorf("64-character derived name err = %v, want length error", err)
	}
	if name, err := ImageTemplateName(strings.Repeat("b", 50), testRootfsImage); err != nil || len(name) != 63 {
		t.Errorf("a 63-character derived name should be accepted: %q, %v", name, err)
	}
	for _, badBase := range []string{"", "Default", "-base", "my_base", "my.base"} {
		if _, err := ImageTemplateName(badBase, testRootfsImage); err == nil || !strings.Contains(err.Error(), "not a valid resource name") {
			t.Errorf("ImageTemplateName(%q) err = %v, want invalid resource name error", badBase, err)
		}
	}
}

func TestGuestVolume(t *testing.T) {
	imgVol := &ateapipb.Volume{Name: GuestVolumeName, Image: &ateapipb.ImageVolumeSource{Reference: testGuestImage}}
	secondImgVol := &ateapipb.Volume{Name: GuestVolumeName, Image: &ateapipb.ImageVolumeSource{Reference: testOtherImage}}
	emptyImgVol := &ateapipb.Volume{Name: GuestVolumeName, Image: &ateapipb.ImageVolumeSource{}}
	dirVol := &ateapipb.Volume{Name: GuestVolumeName, DurableDir: &ateapipb.DurableDirVolumeSource{}}
	layerVol := &ateapipb.Volume{Name: "execd", Image: &ateapipb.ImageVolumeSource{Reference: testOtherImage}}

	for _, tc := range []struct {
		name string
		tmpl *ateapipb.ActorTemplate
		want *ateapipb.Volume
	}{
		{name: "nil template", tmpl: nil, want: nil},
		{name: "no volumes", tmpl: &ateapipb.ActorTemplate{}, want: nil},
		{name: "nil entry and other image volume", tmpl: &ateapipb.ActorTemplate{Volumes: []*ateapipb.Volume{nil, layerVol}}, want: nil},
		{name: "non-image volume named guest", tmpl: &ateapipb.ActorTemplate{Volumes: []*ateapipb.Volume{dirVol}}, want: nil},
		{name: "guest image volume with empty reference", tmpl: &ateapipb.ActorTemplate{Volumes: []*ateapipb.Volume{emptyImgVol}}, want: emptyImgVol},
		{name: "guest image volume after layer and non-image guest", tmpl: &ateapipb.ActorTemplate{Volumes: []*ateapipb.Volume{nil, layerVol, dirVol, imgVol, secondImgVol}}, want: imgVol},
	} {
		if got := GuestVolume(tc.tmpl); got != tc.want {
			t.Errorf("%s: GuestVolume = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestDerivedTemplateBase(t *testing.T) {
	guestVol := &ateapipb.Volume{Name: GuestVolumeName, Image: &ateapipb.ImageVolumeSource{Reference: testGuestImage}}
	layerVol := &ateapipb.Volume{Name: "execd", Image: &ateapipb.ImageVolumeSource{Reference: testOtherImage}}
	dirGuestVol := &ateapipb.Volume{Name: GuestVolumeName, DurableDir: &ateapipb.DurableDirVolumeSource{}}
	maxBase := strings.Repeat("b", 50)

	makeTmpl := func(name string, images []string, vols ...*ateapipb.Volume) *ateapipb.ActorTemplate {
		containers := make([]*ateapipb.Container, len(images))
		for i, img := range images {
			containers[i] = &ateapipb.Container{Image: img}
		}
		return &ateapipb.ActorTemplate{
			Metadata:   &ateapipb.ResourceMetadata{Atespace: "ate-env", Name: name},
			Containers: containers,
			Volumes:    vols,
		}
	}

	for _, tc := range []struct {
		name     string
		tmpl     *ateapipb.ActorTemplate
		wantBase string
		wantOK   bool
	}{
		{
			name:     "derived from base",
			tmpl:     makeTmpl("default-template-0123456789ab", []string{testRootfsImage}, guestVol),
			wantBase: "default-template",
			wantOK:   true,
		},
		{
			name:     "tag and digest",
			tmpl:     makeTmpl("default-template-0123456789ab", []string{"example.com/py:3.12@sha256:" + testRootfsDigest}, guestVol),
			wantBase: "default-template",
			wantOK:   true,
		},
		{
			name:     "single-character base",
			tmpl:     makeTmpl("a-0123456789ab", []string{testRootfsImage}, guestVol),
			wantBase: "a",
			wantOK:   true,
		},
		{
			name:     "63-character derived name",
			tmpl:     makeTmpl(maxBase+"-0123456789ab", []string{testRootfsImage}, guestVol),
			wantBase: maxBase,
			wantOK:   true,
		},
		{
			name:     "derived from a derived template",
			tmpl:     makeTmpl("base-aaaaaaaaaaaa-0123456789ab", []string{testRootfsImage}, guestVol),
			wantBase: "base-aaaaaaaaaaaa",
			wantOK:   true,
		},
		{
			name:     "prefix ending in hyphen matches ImageTemplateName",
			tmpl:     makeTmpl("foo--0123456789ab", []string{testRootfsImage}, guestVol),
			wantBase: "foo-",
			wantOK:   true,
		},
		{
			name:     "guest image volume after runtime layer and non-image guest",
			tmpl:     makeTmpl("default-template-0123456789ab", []string{testRootfsImage}, layerVol, dirGuestVol, guestVol),
			wantBase: "default-template",
			wantOK:   true,
		},
		{
			name:     "first container matches with sidecar",
			tmpl:     makeTmpl("default-template-0123456789ab", []string{testRootfsImage, testOtherImage}, guestVol),
			wantBase: "default-template",
			wantOK:   true,
		},
		{
			name:     "trailing valid digest after earlier marker",
			tmpl:     makeTmpl("default-template-0123456789ab", []string{"example.com/x@sha256:fedcba987654@sha256:" + testRootfsDigest}, guestVol),
			wantBase: "default-template",
			wantOK:   true,
		},
		{
			name: "delete_time set still matches",
			tmpl: &ateapipb.ActorTemplate{
				Metadata: &ateapipb.ResourceMetadata{
					Atespace:   "ate-env",
					Name:       "default-template-0123456789ab",
					DeleteTime: timestamppb.Now(),
				},
				Containers: []*ateapipb.Container{{Image: testRootfsImage}},
				Volumes:    []*ateapipb.Volume{guestVol},
			},
			wantBase: "default-template",
			wantOK:   true,
		},
		{
			name: "earlier marker ignored before trailing valid digest",
			tmpl: makeTmpl("default-template-fedcba987654", []string{"example.com/x@sha256:fedcba987654@sha256:" + testRootfsDigest}, guestVol),
		},
		{
			name: "nil template",
			tmpl: nil,
		},
		{
			name: "nil metadata",
			tmpl: &ateapipb.ActorTemplate{
				Containers: []*ateapipb.Container{{Image: testRootfsImage}},
				Volumes:    []*ateapipb.Volume{guestVol},
			},
		},
		{
			name: "base template without guest volume",
			tmpl: makeTmpl("default-template", []string{testGuestImage}),
		},
		{
			name: "matching name without guest volume",
			tmpl: makeTmpl("default-template-0123456789ab", []string{testRootfsImage}),
		},
		{
			name: "non-image volume named guest",
			tmpl: makeTmpl("default-template-0123456789ab", []string{testRootfsImage}, dirGuestVol),
		},
		{
			name: "other image volume only",
			tmpl: makeTmpl("default-template-0123456789ab", []string{testRootfsImage}, layerVol),
		},
		{
			name: "no containers",
			tmpl: makeTmpl("default-template-0123456789ab", nil, guestVol),
		},
		{
			name: "nil first container",
			tmpl: &ateapipb.ActorTemplate{
				Metadata:   &ateapipb.ResourceMetadata{Name: "default-template-0123456789ab"},
				Containers: []*ateapipb.Container{nil},
				Volumes:    []*ateapipb.Volume{guestVol},
			},
		},
		{
			name: "only second container matches",
			tmpl: makeTmpl("default-template-0123456789ab", []string{testOtherImage, testRootfsImage}, guestVol),
		},
		{
			name: "guest volume with short custom name",
			tmpl: makeTmpl("python", []string{testRootfsImage}, guestVol),
		},
		{
			name: "guest volume with long custom name",
			tmpl: makeTmpl("my-custom-template-name", []string{testRootfsImage}, guestVol),
		},
		{
			name: "empty prefix",
			tmpl: makeTmpl("-0123456789ab", []string{testRootfsImage}, guestVol),
		},
		{
			name: "missing hyphen before digest",
			tmpl: makeTmpl("default-template0123456789ab", []string{testRootfsImage}, guestVol),
		},
		{
			name: "pull probe 16-hex suffix ending in digest prefix",
			tmpl: makeTmpl("pull-probe-00000123456789ab", []string{testRootfsImage}, guestVol),
		},
		{
			name: "wrong digest suffix",
			tmpl: makeTmpl("default-template-0123456789ac", []string{testRootfsImage}, guestVol),
		},
		{
			name: "11-hex digest suffix",
			tmpl: makeTmpl("default-template-0123456789a", []string{testRootfsImage}, guestVol),
		},
		{
			name: "13-hex digest suffix",
			tmpl: makeTmpl("default-template-0123456789abc", []string{testRootfsImage}, guestVol),
		},
		{
			name: "64-character name",
			tmpl: makeTmpl(maxBase+"b-0123456789ab", []string{testRootfsImage}, guestVol),
		},
		{
			name: "uppercase base",
			tmpl: makeTmpl("Default-0123456789ab", []string{testRootfsImage}, guestVol),
		},
		{
			name: "leading hyphen base",
			tmpl: makeTmpl("-base-0123456789ab", []string{testRootfsImage}, guestVol),
		},
		{
			name: "underscore in base",
			tmpl: makeTmpl("my_base-0123456789ab", []string{testRootfsImage}, guestVol),
		},
		{
			name: "multibyte UTF-8 across suffix boundary",
			tmpl: makeTmpl("aé0123456789ab", []string{testRootfsImage}, guestVol),
		},
		{
			name: "unpinned image",
			tmpl: makeTmpl("default-template-0123456789ab", []string{"python:3.12"}, guestVol),
		},
		{
			name: "short sha256 digest",
			tmpl: makeTmpl("default-template-0123456789ab", []string{"example.com/py@sha256:0123456789ab"}, guestVol),
		},
		{
			name: "uppercase sha256 digest",
			tmpl: makeTmpl("default-template-0123456789AB", []string{"example.com/py@sha256:" + strings.ToUpper(testRootfsDigest)}, guestVol),
		},
		{
			name: "uppercase sha256 digest tail",
			tmpl: makeTmpl("default-template-0123456789ab", []string{"example.com/py@sha256:" + testRootfsDigest[:12] + strings.ToUpper(testRootfsDigest[12:])}, guestVol),
		},
		{
			name: "sha512 digest",
			tmpl: makeTmpl("default-template-0123456789ab", []string{"example.com/py@sha512:" + testRootfsDigest + testRootfsDigest}, guestVol),
		},
		{
			name: "trailing text after sha256 digest",
			tmpl: makeTmpl("default-template-0123456789ab", []string{testRootfsImage + "/extra"}, guestVol),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base, ok := DerivedTemplateBase(tc.tmpl)
			if base != tc.wantBase || ok != tc.wantOK {
				t.Errorf("DerivedTemplateBase = (%q, %v), want (%q, %v)", base, ok, tc.wantBase, tc.wantOK)
			}
			if got := IsDerivedTemplate(tc.tmpl); got != tc.wantOK {
				t.Errorf("IsDerivedTemplate = %v, want %v", got, tc.wantOK)
			}
		})
	}
}
