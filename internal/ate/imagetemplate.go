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
	"fmt"
	"regexp"

	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
)

// GuestVolumeName is the name of the image volume carrying the guest in a
// template whose container runs a rootfs image.
const GuestVolumeName = "guest"

// ImageTemplateDigestLen is how many hex digits of the digest go into a
// derived template's name: enough to make collisions a non-concern and short
// enough to keep the name a valid k8s short name next to a base name of up to
// 50 characters.
const ImageTemplateDigestLen = 12

var digestRef = regexp.MustCompile(`@sha256:([0-9a-f]{64})$`)

// shortName is the shape Substrate accepts for a resource name (k8s short
// name): lowercase alphanumerics and '-', at most 63 characters.
var shortName = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)

const maxShortNameLen = 63

// ImageDigest returns the 64-character lowercase hex digest of an image
// reference ending in @sha256:<64 hex>, or an error otherwise. It accepts only
// sha256 and does not validate the repository prefix. Substrate requires
// pinned images in ActorTemplates because changing the image invalidates
// snapshots.
func ImageDigest(image string) (string, error) {
	m := digestRef.FindStringSubmatch(image)
	if m == nil {
		return "", fmt.Errorf("image %q is not pinned by digest (want repo@sha256:<64 hex>)", image)
	}
	return m[1], nil
}

// ImageTemplateName is the name of the ActorTemplate derived from base for
// image: "<base>-<first 12 hex digits of the digest>".
func ImageTemplateName(base, image string) (string, error) {
	digest, err := ImageDigest(image)
	if err != nil {
		return "", err
	}
	name := base + "-" + digest[:ImageTemplateDigestLen]
	if len(name) > maxShortNameLen {
		return "", fmt.Errorf("derived template name %q is %d characters, the limit is %d; use a shorter base template name",
			name, len(name), maxShortNameLen)
	}
	if !shortName.MatchString(name) {
		return "", fmt.Errorf("derived template name %q is not a valid resource name (lowercase alphanumerics and '-')", name)
	}
	return name, nil
}

// GuestVolume returns tmpl's first image volume named GuestVolumeName, or nil
// when tmpl has none (the guest runs as the container image). Other image
// volumes (extra runtime layers) and non-image volumes named GuestVolumeName
// do not count.
func GuestVolume(tmpl *ateapipb.ActorTemplate) *ateapipb.Volume {
	for _, v := range tmpl.GetVolumes() {
		if v.GetName() == GuestVolumeName && v.GetImage() != nil {
			return v
		}
	}
	return nil
}

// DerivedTemplateBase reports whether tmpl has the shape of a derived image
// template and returns its base template name when it does. A template counts
// as derived when it has an image volume named GuestVolumeName and its name
// equals ImageTemplateName(base, image), where image is its first container's
// image and base is its name without the trailing "-<12 hex>" suffix.
//
// Substrate's ResourceMetadata carries no labels or annotations, so an
// operator-created template of the same shape also matches. ImageTemplateName
// validates only the full derived name, so base may end in '-' (for example,
// "foo--<12 hex>" returns "foo-"). DerivedTemplateBase ignores
// metadata.delete_time. Callers that exclude deleting templates must check
// that field themselves.
func DerivedTemplateBase(tmpl *ateapipb.ActorTemplate) (base string, ok bool) {
	if GuestVolume(tmpl) == nil {
		return "", false
	}
	containers := tmpl.GetContainers()
	if len(containers) == 0 {
		return "", false
	}
	name := tmpl.GetMetadata().GetName()
	const suffixLen = 1 + ImageTemplateDigestLen
	if len(name) <= suffixLen {
		return "", false
	}
	prefix := name[:len(name)-suffixLen]
	want, err := ImageTemplateName(prefix, containers[0].GetImage())
	if err != nil || want != name {
		return "", false
	}
	return prefix, true
}

// IsDerivedTemplate reports whether tmpl has the shape of a derived image
// template, using the rule of DerivedTemplateBase.
func IsDerivedTemplate(tmpl *ateapipb.ActorTemplate) bool {
	_, ok := DerivedTemplateBase(tmpl)
	return ok
}
