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

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/agent-substrate/env/internal/apiservice"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"sigs.k8s.io/yaml"
)

// authnPolicy is an authorization policy that binds an mTLS and an OIDC
// principal, which --api-client-ca and --api-oidc-config-file need.
const authnPolicy = `bindings:
  - members:
      - mtls:spiffe://cluster.local/ns/team-a/sa/trainer
      - oidc:cluster:system:serviceaccount:team-a:trainer
    atespaces: [team-a]
`

// externalOIDCConfig names issuers outside the cluster only, verbatim with a
// comment so the test sees that the manifest copies the file unchanged.
const externalOIDCConfig = `# Issuers outside the cluster.
jwtProviders:
  - name: google
    issuer: https://accounts.google.com
    audiences: [https://ate-env-api.example.com]
  - name: gke
    issuer: https://container.googleapis.com/v1/projects/p/locations/l/clusters/c
    audiences: [ate-env-api]
`

// discoveryOIDCConfig names the cluster's own issuer with the discovery
// token path of the manifest.
const discoveryOIDCConfig = `jwtProviders:
  - name: cluster
    issuer: https://kubernetes.default.svc.cluster.local
    audiences: [ate-env-api]
    certificateAuthorityFile: /var/run/secrets/ate-env-oidc/ca.crt
    discoveryTokenFile: /var/run/secrets/ate-env-oidc/token
`

// writeTestFile writes content to name under dir and returns its path.
func writeTestFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// findVolume returns the volume and the container mount named name, or
// nils.
func findVolume(pod corev1.PodSpec, name string) (*corev1.Volume, *corev1.VolumeMount) {
	var vol *corev1.Volume
	var mount *corev1.VolumeMount
	for i := range pod.Volumes {
		if pod.Volumes[i].Name == name {
			vol = &pod.Volumes[i]
		}
	}
	for i := range pod.Containers[0].VolumeMounts {
		if pod.Containers[0].VolumeMounts[i].Name == name {
			mount = &pod.Containers[0].VolumeMounts[i]
		}
	}
	return vol, mount
}

// checkPodInvariants checks the invariants of MH-1 and MH-2 and that the pod
// uses each volume name and mount path once.
func checkPodInvariants(t *testing.T, pod corev1.PodSpec) {
	t.Helper()
	checkUniqueVolumesAndMounts(t, pod)
	checkRestrictedSecurityContext(t, pod)
	checkAPIMountsReadOnly(t, pod)
}

// TestCA17ManifestClientCA: CA-17, --api-client-ca=podidentity projects the
// podidentity ClusterTrustBundle and passes it to -tls-client-ca-file, with
// either TLS source.
func TestCA17ManifestClientCA(t *testing.T) {
	policy := writeTestFile(t, t.TempDir(), "policy.yaml", authnPolicy)
	for name, tls := range map[string][]string{
		"podcert": {"--api-tls=podcert"},
		"secret":  {"--api-tls=secret", "--api-tls-secret=api-cert"},
	} {
		t.Run(name, func(t *testing.T) {
			args := append([]string{"--api-client-ca=podidentity", "--api-authz-policy-file=" + policy}, tls...)
			pod := manifestDeployment(t, args...).Spec.Template.Spec
			c := pod.Containers[0]
			if want := "-tls-client-ca-file=/run/podidentity-ca/trust-bundle.pem"; !slices.Contains(c.Args, want) {
				t.Errorf("args %v lack %q", c.Args, want)
			}
			vol, mount := findVolume(pod, "podidentity-ca")
			if vol == nil || mount == nil {
				t.Fatalf("pod lacks the podidentity-ca volume or mount: %+v", pod.Volumes)
			}
			if mount.MountPath != "/run/podidentity-ca" || !mount.ReadOnly || mount.SubPath != "" {
				t.Errorf("mount %+v, want /run/podidentity-ca read-only without subPath", mount)
			}
			if vol.Projected == nil || len(vol.Projected.Sources) != 1 || vol.Projected.Sources[0].ClusterTrustBundle == nil {
				t.Fatalf("volume %+v, want one ClusterTrustBundle projection", vol.VolumeSource)
			}
			ctb := vol.Projected.Sources[0].ClusterTrustBundle
			if ctb.SignerName == nil || *ctb.SignerName != "podidentity.podcert.ate.dev/identity" || ctb.Path != "trust-bundle.pem" ||
				ctb.LabelSelector == nil || ctb.LabelSelector.MatchLabels["podcert.ate.dev/canarying"] != "live" {
				t.Errorf("ClusterTrustBundle %+v, want the live podidentity bundle at trust-bundle.pem", ctb)
			}
			checkPodInvariants(t, pod)
		})
	}
	t.Run("with --network-policy", func(t *testing.T) {
		out, err := runManifest(t, "--api-client-ca=podidentity", "--api-authz-policy-file="+policy, "--api-tls=podcert", "--network-policy")
		if err != nil {
			t.Fatalf("manifest: %v", err)
		}
		if !strings.Contains(out, "-tls-client-ca-file=") {
			t.Errorf("manifest lacks -tls-client-ca-file:\n%s", out)
		}
	})
	t.Run("off by default", func(t *testing.T) {
		pod := manifestDeployment(t, "--api-tls=podcert", "--api-authz-policy-file="+policy).Spec.Template.Spec
		for _, a := range pod.Containers[0].Args {
			if strings.HasPrefix(a, "-tls-client-ca-file") {
				t.Errorf("args render %s without --api-client-ca", a)
			}
		}
		if vol, mount := findVolume(pod, "podidentity-ca"); vol != nil || mount != nil {
			t.Errorf("pod has the podidentity-ca volume without --api-client-ca")
		}
	})
	t.Run("unknown value", func(t *testing.T) {
		for _, v := range []string{"", "servicedns", "PodIdentity"} {
			checkManifestFails(t, []string{"--api-client-ca=" + v, "--api-authz-policy-file=" + policy, "--api-tls=podcert"}, "--api-client-ca", "want podidentity")
		}
	})
}

// TestCA17ManifestOIDCConfig: CA-17, --api-oidc-config-file checks the file
// with the start checks of CA-27, fetches no discovery document, fails with
// no output when the file is not valid, renders it into a ConfigMap mounted
// read-only, passes -oidc-config-file and puts the SHA-256 of the file in a
// pod annotation.
func TestCA17ManifestOIDCConfig(t *testing.T) {
	dir := t.TempDir()
	policy := writeTestFile(t, dir, "policy.yaml", authnPolicy)

	t.Run("valid", func(t *testing.T) {
		cfgPath := writeTestFile(t, dir, "oidc.yaml", externalOIDCConfig)
		out, err := runManifest(t, "--namespace=custom-ns", "--api-authz-policy-file="+policy, "--api-oidc-config-file="+cfgPath)
		if err != nil {
			t.Fatalf("manifest: %v", err)
		}
		docs := decodeManifestDocs(t, out)
		cm, dep := docs.cms["ate-env-api-oidc-config"], docs.dep
		if cm == nil || dep == nil {
			t.Fatalf("manifest has ConfigMap %v and Deployment %v, want both:\n%s", cm != nil, dep != nil, out)
		}
		if docs.order["ConfigMap/ate-env-api-oidc-config"] >= docs.order["Deployment/ate-env-api"] {
			t.Error("the OIDC ConfigMap must precede the Deployment")
		}
		if cm.Namespace != "custom-ns" || cm.Labels["app"] != apiName {
			t.Errorf("ConfigMap meta %+v, want namespace custom-ns and app=%s", cm.ObjectMeta, apiName)
		}
		if len(cm.Data) != 1 || cm.Data["oidc.yaml"] != externalOIDCConfig {
			t.Errorf("ConfigMap data %q, want the file verbatim under oidc.yaml", cm.Data)
		}
		// The rendered content loads in ate-env-api.
		if _, err := apiservice.NewOIDCAuthFromFile(writeTestFile(t, dir, "roundtrip.yaml", cm.Data["oidc.yaml"])); err != nil {
			t.Errorf("NewOIDCAuthFromFile on the rendered ConfigMap: %v", err)
		}
		pod := dep.Spec.Template
		c := pod.Spec.Containers[0]
		if want := "-oidc-config-file=/etc/ate-env/oidc/oidc.yaml"; !slices.Contains(c.Args, want) {
			t.Errorf("args %v lack %q", c.Args, want)
		}
		vol, mount := findVolume(pod.Spec, "oidc-config")
		if vol == nil || mount == nil {
			t.Fatalf("pod lacks the oidc-config volume or mount")
		}
		if mount.MountPath != "/etc/ate-env/oidc" || !mount.ReadOnly || mount.SubPath != "" {
			t.Errorf("mount %+v, want /etc/ate-env/oidc read-only without subPath", mount)
		}
		if vol.ConfigMap == nil || vol.ConfigMap.Name != cm.Name || len(vol.ConfigMap.Items) != 0 {
			t.Errorf("volume %+v, want the whole ConfigMap %s", vol.VolumeSource, cm.Name)
		}
		if got, want := pod.Annotations["ate-env.dev/oidc-config-sha256"], fmt.Sprintf("%x", sha256.Sum256([]byte(externalOIDCConfig))); got != want {
			t.Errorf("annotation ate-env.dev/oidc-config-sha256 = %q, want %q", got, want)
		}
		checkPodInvariants(t, pod.Spec)
	})

	t.Run("changed file changes the annotation", func(t *testing.T) {
		hash := func(content string) string {
			p := writeTestFile(t, t.TempDir(), "oidc.yaml", content)
			return manifestDeployment(t, "--api-authz-policy-file="+policy, "--api-oidc-config-file="+p).Spec.Template.Annotations["ate-env.dev/oidc-config-sha256"]
		}
		a, b := hash(externalOIDCConfig), hash(externalOIDCConfig+"# changed\n")
		if a == "" || a == b {
			t.Errorf("annotations %q and %q, want two different hashes", a, b)
		}
	})

	t.Run("metrics annotations kept", func(t *testing.T) {
		p := writeTestFile(t, t.TempDir(), "oidc.yaml", externalOIDCConfig)
		ann := manifestDeployment(t, "--metrics-port=9090", "--api-authz-policy-file="+policy, "--api-oidc-config-file="+p).Spec.Template.Annotations
		if ann["prometheus.io/scrape"] != "true" || ann["ate-env.dev/oidc-config-sha256"] == "" {
			t.Errorf("annotations %v, want the scrape and the OIDC hash annotations", ann)
		}
	})

	t.Run("no discovery fetch", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			http.Error(w, "unexpected", http.StatusInternalServerError)
		}))
		defer srv.Close()
		p := writeTestFile(t, t.TempDir(), "oidc.yaml", "jwtProviders:\n  - name: local\n    issuer: "+srv.URL+"\n    audiences: [ate-env-api]\n")
		if _, err := runManifest(t, "--api-authz-policy-file="+policy, "--api-oidc-config-file="+p); err != nil {
			t.Fatalf("manifest: %v", err)
		}
		if n := hits.Load(); n != 0 {
			t.Errorf("the issuer got %d requests, want none", n)
		}
	})

	t.Run("invalid", func(t *testing.T) {
		for name, content := range map[string]string{
			"unknown field":     "jwtProviders:\n  - name: a\n    issuer: https://a.example\n    audiences: [x]\n    jwksURI: https://a.example/keys\n",
			"duplicate name":    "jwtProviders:\n  - name: a\n    issuer: https://a.example\n    audiences: [x]\n  - name: a\n    issuer: https://b.example\n    audiences: [x]\n",
			"duplicate issuer":  "jwtProviders:\n  - name: a\n    issuer: https://a.example\n    audiences: [x]\n  - name: b\n    issuer: https://a.example\n    audiences: [x]\n",
			"name with colon":   "jwtProviders:\n  - name: a:b\n    issuer: https://a.example\n    audiences: [x]\n",
			"name with star":    "jwtProviders:\n  - name: a*\n    issuer: https://a.example\n    audiences: [x]\n",
			"http issuer":       "jwtProviders:\n  - name: a\n    issuer: http://a.example\n    audiences: [x]\n",
			"no audiences":      "jwtProviders:\n  - name: a\n    issuer: https://a.example\n",
			"token without CA":  "jwtProviders:\n  - name: a\n    issuer: https://a.example\n    audiences: [x]\n    discoveryTokenFile: /var/run/secrets/ate-env-oidc/token\n",
			"no providers":      "jwtProviders: []\n",
			"empty file":        "",
			"two YAML docs":     externalOIDCConfig + "---\n" + externalOIDCConfig,
			"wrong key case":    "jwtproviders:\n  - name: a\n    issuer: https://a.example\n    audiences: [x]\n",
			"not a YAML object": "- a\n",
		} {
			t.Run(name, func(t *testing.T) {
				p := writeTestFile(t, t.TempDir(), "oidc.yaml", content)
				checkManifestFails(t, []string{"--api-authz-policy-file=" + policy, "--api-oidc-config-file=" + p}, "--api-oidc-config-file")
			})
		}
		notUTF8 := writeTestFile(t, t.TempDir(), "oidc.yaml", "jwtProviders:\n  - name: \xff\n    issuer: https://a.example\n    audiences: [x]\n")
		checkManifestFails(t, []string{"--api-authz-policy-file=" + policy, "--api-oidc-config-file=" + notUTF8}, "--api-oidc-config-file", "UTF-8")
		checkManifestFails(t, []string{"--api-authz-policy-file=" + policy, "--api-oidc-config-file="}, "--api-oidc-config-file", "empty")
		checkManifestFails(t, []string{"--api-authz-policy-file=" + policy, "--api-oidc-config-file=" + filepath.Join(dir, "missing.yaml")}, "--api-oidc-config-file")
		checkManifestFails(t, []string{"--api-authz-policy-file=" + policy, "--api-oidc-config-file=" + dir}, "--api-oidc-config-file")
		big := writeTestFile(t, t.TempDir(), "big.yaml", externalOIDCConfig+"#"+strings.Repeat("x", maxConfigMapBytes)+"\n")
		checkManifestFails(t, []string{"--api-authz-policy-file=" + policy, "--api-oidc-config-file=" + big}, "--api-oidc-config-file", "1 MiB")
	})
}

// manifestClusterRoleBinding decodes the ClusterRoleBinding of out, or
// returns nil when it has none.
func manifestClusterRoleBinding(t *testing.T, out string) *rbacv1.ClusterRoleBinding {
	t.Helper()
	doc, ok := reporterDocs(t, out)["ClusterRoleBinding"]
	if !ok {
		return nil
	}
	var crb rbacv1.ClusterRoleBinding
	if err := yaml.Unmarshal([]byte(doc), &crb); err != nil {
		t.Fatal(err)
	}
	return &crb
}

// TestCA17ManifestOIDCDiscoveryMounts: CA-17, a provider whose
// discoveryTokenFile is /var/run/secrets/ate-env-oidc/token gets a projected
// ServiceAccount token there, kube-root-ca.crt at
// /var/run/secrets/ate-env-oidc/ca.crt, and a ClusterRoleBinding of
// system:service-account-issuer-discovery to the ate-env-api ServiceAccount.
func TestCA17ManifestOIDCDiscoveryMounts(t *testing.T) {
	dir := t.TempDir()
	policy := writeTestFile(t, dir, "policy.yaml", authnPolicy)
	// One provider on the discovery path is enough, next to external ones.
	content := discoveryOIDCConfig + "  - name: google\n    issuer: https://accounts.google.com\n    audiences: [https://ate-env-api.example.com]\n"
	p := writeTestFile(t, dir, "oidc.yaml", content)
	out, err := runManifest(t, "--namespace=custom-ns", "--api-authz-policy-file="+policy, "--api-oidc-config-file="+p)
	if err != nil {
		t.Fatalf("manifest: %v", err)
	}
	docs := decodeManifestDocs(t, out)
	pod := docs.dep.Spec.Template.Spec
	vol, mount := findVolume(pod, "ate-env-oidc")
	if vol == nil || mount == nil {
		t.Fatalf("pod lacks the ate-env-oidc volume or mount: %+v", pod.Volumes)
	}
	if mount.MountPath != "/var/run/secrets/ate-env-oidc" || !mount.ReadOnly || mount.SubPath != "" {
		t.Errorf("mount %+v, want /var/run/secrets/ate-env-oidc read-only without subPath", mount)
	}
	if vol.Projected == nil || len(vol.Projected.Sources) != 2 {
		t.Fatalf("volume %+v, want a projection of two sources", vol.VolumeSource)
	}
	tok, ca := vol.Projected.Sources[0].ServiceAccountToken, vol.Projected.Sources[1].ConfigMap
	if tok == nil || tok.Path != "token" || tok.Audience != "" || tok.ExpirationSeconds == nil || *tok.ExpirationSeconds != 600 {
		t.Errorf("token projection %+v, want path token, the API server's default audience and 600 s", tok)
	}
	if ca == nil || ca.Name != "kube-root-ca.crt" || len(ca.Items) != 1 || ca.Items[0].Key != "ca.crt" || ca.Items[0].Path != "ca.crt" {
		t.Errorf("CA projection %+v, want kube-root-ca.crt key ca.crt at ca.crt", ca)
	}
	// The pod still mounts no automatic Kubernetes API token.
	if a := pod.AutomountServiceAccountToken; a == nil || *a {
		t.Error("the pod automounts the Kubernetes API token")
	}
	checkPodInvariants(t, pod)

	crb := manifestClusterRoleBinding(t, out)
	if crb == nil {
		t.Fatalf("manifest lacks a ClusterRoleBinding:\n%s", out)
	}
	if crb.Name != "custom-ns:ate-env-api-issuer-discovery" || crb.Namespace != "" {
		t.Errorf("ClusterRoleBinding meta %+v, want name custom-ns:ate-env-api-issuer-discovery", crb.ObjectMeta)
	}
	if crb.RoleRef != (rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "system:service-account-issuer-discovery"}) {
		t.Errorf("roleRef %+v, want ClusterRole system:service-account-issuer-discovery", crb.RoleRef)
	}
	if len(crb.Subjects) != 1 || crb.Subjects[0] != (rbacv1.Subject{Kind: "ServiceAccount", Name: apiName, Namespace: "custom-ns"}) {
		t.Errorf("subjects %+v, want the ate-env-api ServiceAccount of custom-ns", crb.Subjects)
	}
	if docs.order["ClusterRoleBinding/"+crb.Name] >= docs.order["Deployment/ate-env-api"] {
		t.Error("the ClusterRoleBinding must precede the Deployment")
	}
	for _, k := range docs.kinds {
		if k == "ClusterRole" || k == "Role" {
			t.Errorf("manifest renders a %s; the binding uses the built-in ClusterRole", k)
		}
	}

	// Unclean paths that clean to the discovery paths still trigger the mount and binding.
	unclean := strings.ReplaceAll(discoveryOIDCConfig, "/var/run/secrets/ate-env-oidc/token", "/var/run/secrets//ate-env-oidc/token")
	unclean = strings.ReplaceAll(unclean, "/var/run/secrets/ate-env-oidc/ca.crt", "/var/run/secrets/ate-env-oidc/../ate-env-oidc/ca.crt")
	up := writeTestFile(t, dir, "oidc-unclean.yaml", unclean)
	uout, err := runManifest(t, "--namespace=custom-ns", "--api-authz-policy-file="+policy, "--api-oidc-config-file="+up)
	if err != nil {
		t.Fatalf("manifest (unclean discovery paths): %v", err)
	}
	if vol, mount := findVolume(decodeManifestDocs(t, uout).dep.Spec.Template.Spec, "ate-env-oidc"); vol == nil || mount == nil {
		t.Error("unclean discovery paths did not render the ate-env-oidc volume and mount")
	}
	if crb := manifestClusterRoleBinding(t, uout); crb == nil {
		t.Error("unclean discovery paths did not render the ClusterRoleBinding")
	}
}

// TestCA17ManifestNoDiscoveryForExternalIssuers: CA-17, a file whose
// providers do not name /var/run/secrets/ate-env-oidc/token gets neither the
// discovery mounts nor the ClusterRoleBinding.
func TestCA17ManifestNoDiscoveryForExternalIssuers(t *testing.T) {
	dir := t.TempDir()
	policy := writeTestFile(t, dir, "policy.yaml", authnPolicy)
	for name, content := range map[string]string{
		"external issuers": externalOIDCConfig,
		"other token path": "jwtProviders:\n  - name: cluster\n    issuer: https://kubernetes.default.svc.cluster.local\n    audiences: [ate-env-api]\n    certificateAuthorityFile: /etc/oidc/ca.crt\n    discoveryTokenFile: /etc/oidc/token\n",
	} {
		t.Run(name, func(t *testing.T) {
			p := writeTestFile(t, t.TempDir(), "oidc.yaml", content)
			out, err := runManifest(t, "--api-authz-policy-file="+policy, "--api-oidc-config-file="+p)
			if err != nil {
				t.Fatalf("manifest: %v", err)
			}
			if crb := manifestClusterRoleBinding(t, out); crb != nil {
				t.Errorf("manifest renders ClusterRoleBinding %s", crb.Name)
			}
			pod := decodeManifestDocs(t, out).dep.Spec.Template.Spec
			if vol, mount := findVolume(pod, "ate-env-oidc"); vol != nil || mount != nil {
				t.Error("pod has the ate-env-oidc volume")
			}
			for _, v := range pod.Volumes {
				if v.Projected == nil || v.Name == "ateapi-token" {
					continue
				}
				for _, s := range v.Projected.Sources {
					if s.ServiceAccountToken != nil {
						t.Errorf("volume %s projects a ServiceAccount token", v.Name)
					}
				}
			}
		})
	}
}

// TestCA17ManifestDiscoveryPathsTogether: CA-17, a provider that names one
// file of /var/run/secrets/ate-env-oidc without the other, or another file
// there, fails with no output, because the manifest mounts both or neither.
func TestCA17ManifestDiscoveryPathsTogether(t *testing.T) {
	policy := writeTestFile(t, t.TempDir(), "policy.yaml", authnPolicy)
	const head = "jwtProviders:\n  - name: cluster\n    issuer: https://kubernetes.default.svc.cluster.local\n    audiences: [ate-env-api]\n"
	for name, files := range map[string]string{
		"token with another CA":         "    certificateAuthorityFile: /etc/oidc/ca.crt\n    discoveryTokenFile: /var/run/secrets/ate-env-oidc/token\n",
		"CA without token":              "    certificateAuthorityFile: /var/run/secrets/ate-env-oidc/ca.crt\n",
		"CA with another token":         "    certificateAuthorityFile: /var/run/secrets/ate-env-oidc/ca.crt\n    discoveryTokenFile: /etc/oidc/token\n",
		"other file in directory":       "    certificateAuthorityFile: /var/run/secrets/ate-env-oidc/other.pem\n",
		"unclean token with another CA": "    certificateAuthorityFile: /etc/oidc/ca.crt\n    discoveryTokenFile: /var/run/secrets//ate-env-oidc/token\n",
		"unclean other file in dir":     "    certificateAuthorityFile: /var/run/secrets/ate-env-oidc/../ate-env-oidc/other.pem\n",
	} {
		t.Run(name, func(t *testing.T) {
			p := writeTestFile(t, t.TempDir(), "oidc.yaml", head+files)
			checkManifestFails(t, []string{"--api-authz-policy-file=" + policy, "--api-oidc-config-file=" + p}, "--api-oidc-config-file", "/var/run/secrets/ate-env-oidc/token")
		})
	}
}

// TestCA17ManifestFlagConflicts: CA-17, --api-client-ca with --api-tls=off,
// either flag with --insecure-no-auth, and --api-oidc-config-file with
// --network-policy without the required issuer egress flag fail with no output.
func TestCA17ManifestFlagConflicts(t *testing.T) {
	dir := t.TempDir()
	policy := writeTestFile(t, dir, "policy.yaml", authnPolicy+"  - members: [anonymous]\n    atespaces: [ate-env]\n")
	oidc := writeTestFile(t, dir, "oidc.yaml", externalOIDCConfig)
	clusterOIDC := writeTestFile(t, dir, "cluster-oidc.yaml", discoveryOIDCConfig)
	for _, tc := range []struct {
		args  []string
		flags []string
	}{
		{[]string{"--api-client-ca=podidentity", "--api-tls=off"}, []string{"--api-client-ca", "--api-tls", "-tls-cert-file"}},
		{[]string{"--api-client-ca=podidentity", "--api-tls=podcert", "--insecure-no-auth"}, []string{"--api-client-ca", "--insecure-no-auth"}},
		{[]string{"--api-oidc-config-file=" + oidc, "--insecure-no-auth"}, []string{"--api-oidc-config-file", "--insecure-no-auth"}},
		{[]string{"--api-oidc-config-file=" + oidc, "--network-policy"}, []string{"--api-oidc-config-file", "--network-policy", "--network-policy-oidc-issuer"}},
		{[]string{"--api-oidc-config-file=" + clusterOIDC, "--network-policy"}, []string{"--api-oidc-config-file", "--network-policy", "--network-policy-kube-api"}},
	} {
		checkManifestFails(t, append([]string{"--api-authz-policy-file=" + policy}, tc.args...), tc.flags...)
	}
}

// TestMH17NetworkPolicyOIDCIssuers: MH-10 and MH-17, --network-policy with
// --api-oidc-config-file uses --network-policy-kube-api for cluster-issuer
// providers (without requiring --environment-metadata) and
// --network-policy-oidc-issuer for external providers, deduplicates peers,
// requires both for mixed configs, and rejects unused or malformed flags.
func TestMH17NetworkPolicyOIDCIssuers(t *testing.T) {
	dir := t.TempDir()
	policy := writeTestFile(t, dir, "policy.yaml", authnPolicy)
	clusterOIDC := writeTestFile(t, dir, "cluster-oidc.yaml", discoveryOIDCConfig)
	externalOIDC := writeTestFile(t, dir, "external-oidc.yaml", externalOIDCConfig)
	mixedOIDC := writeTestFile(t, dir, "mixed-oidc.yaml", discoveryOIDCConfig+`  - name: google
    issuer: https://accounts.google.com
    audiences: [https://ate-env-api.example.com]
`)
	ipRule := func(cidr string, port int32) networkingv1.NetworkPolicyEgressRule {
		return networkingv1.NetworkPolicyEgressRule{
			To:    []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{CIDR: cidr}}},
			Ports: tcpPorts(port),
		}
	}

	for _, tc := range []struct {
		name  string
		extra []string
		want  []networkingv1.NetworkPolicyEgressRule
	}{
		{
			name: "cluster issuer reuses --network-policy-kube-api without --environment-metadata",
			extra: []string{
				"--api-authz-policy-file=" + policy,
				"--api-oidc-config-file=" + clusterOIDC,
				"--network-policy-kube-api=172.18.0.2:6443",
			},
			want: []networkingv1.NetworkPolicyEgressRule{ipRule("172.18.0.2/32", 6443)},
		},
		{
			name: "cluster issuer with --environment-metadata shares --network-policy-kube-api",
			extra: []string{
				"--api-authz-policy-file=" + policy,
				"--api-oidc-config-file=" + clusterOIDC,
				"--environment-metadata",
				"--network-policy-kube-api=10.0.0.2:443",
			},
			want: []networkingv1.NetworkPolicyEgressRule{ipRule("10.0.0.2/32", 443)},
		},
		{
			name: "external issuer ipv4, cidr, ipv6, ipv6 cidr, and deduplication",
			extra: []string{
				"--api-authz-policy-file=" + policy,
				"--api-oidc-config-file=" + externalOIDC,
				"--network-policy-oidc-issuer=203.0.113.10:443,203.0.113.10/32:443,203.0.113.0/24:443",
				"--network-policy-oidc-issuer=[2001:db8::1]:443",
				"--network-policy-oidc-issuer=[2001:db8::/48]:8443",
			},
			want: []networkingv1.NetworkPolicyEgressRule{
				ipRule("203.0.113.10/32", 443),
				ipRule("203.0.113.0/24", 443),
				ipRule("2001:db8::1/128", 443),
				ipRule("2001:db8::/48", 8443),
			},
		},
		{
			name: "mixed cluster and external issuers emit both and deduplicate overlap",
			extra: []string{
				"--api-authz-policy-file=" + policy,
				"--api-oidc-config-file=" + mixedOIDC,
				"--network-policy-kube-api=10.0.0.2:443",
				"--network-policy-oidc-issuer=10.0.0.2/32:443,203.0.113.10:443",
			},
			want: []networkingv1.NetworkPolicyEgressRule{
				ipRule("10.0.0.2/32", 443),
				ipRule("203.0.113.10/32", 443),
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			np := manifestNetworkPolicy(t, tc.extra...)
			if want := append(mh9Egress(), tc.want...); !reflect.DeepEqual(np.Spec.Egress, want) {
				t.Errorf("egress = %+v, want %+v", np.Spec.Egress, want)
			}
		})
	}

	// Missing required peer flags fail with no output.
	checkManifestFails(t, []string{
		"--network-policy", "--api-authz-policy-file=" + policy, "--api-oidc-config-file=" + clusterOIDC,
		"--environment-metadata",
	}, "--network-policy-kube-api", "--environment-metadata", "--api-oidc-config-file")
	checkManifestFails(t, []string{
		"--network-policy", "--api-authz-policy-file=" + policy, "--api-oidc-config-file=" + mixedOIDC,
		"--network-policy-oidc-issuer=203.0.113.10:443",
	}, "--network-policy-kube-api", "--api-oidc-config-file")
	checkManifestFails(t, []string{
		"--network-policy", "--api-authz-policy-file=" + policy, "--api-oidc-config-file=" + mixedOIDC,
		"--network-policy-kube-api=10.0.0.2:443",
	}, "--network-policy-oidc-issuer", "--api-oidc-config-file")

	// Unused peer flags fail with no output.
	checkManifestFails(t, []string{
		"--network-policy", "--network-policy-oidc-issuer=203.0.113.10:443",
	}, "--network-policy-oidc-issuer", "--api-oidc-config-file")
	checkManifestFails(t, []string{
		"--network-policy", "--network-policy-oidc-issuer=",
	}, "--network-policy-oidc-issuer", "--api-oidc-config-file")
	checkManifestFails(t, []string{
		"--network-policy", "--api-authz-policy-file=" + policy, "--api-oidc-config-file=" + clusterOIDC,
		"--network-policy-kube-api=10.0.0.2:443", "--network-policy-oidc-issuer=203.0.113.10:443",
	}, "--network-policy-oidc-issuer", "--network-policy-kube-api")
	checkManifestFails(t, []string{
		"--network-policy", "--api-authz-policy-file=" + policy, "--api-oidc-config-file=" + externalOIDC,
		"--network-policy-oidc-issuer=203.0.113.10:443", "--network-policy-kube-api=10.0.0.2:443",
	}, "--network-policy-kube-api")

	// Repeated empty values must not be silently dropped by flag parsing.
	checkManifestFails(t, []string{
		"--network-policy", "--api-authz-policy-file=" + policy, "--api-oidc-config-file=" + externalOIDC,
		"--network-policy-oidc-issuer=203.0.113.10:443", "--network-policy-oidc-issuer=",
	}, "--network-policy-oidc-issuer")

	// Invalid --network-policy-oidc-issuer values fail with no output.
	for _, v := range []string{
		"203.0.113.10", "203.0.113.10:", ":443", "203.0.113.10:0", "203.0.113.10:65536",
		"203.0.113.10:-1", "203.0.113.10:+443", "203.0.113.10:https", "accounts.google.com:443",
		"[::ffff:203.0.113.10]:443", "[::ffff:203.0.113.0/120]:443", "203.0.113.1/24:443",
		"203.0.113.0/33:443", "2001:db8::1:443", "[fe80::1%eth0]:443", "",
		"203.0.113.10:443,", "203.0.113.10:443\n203.0.113.11:443", "203.0.113.10:443\nbad",
	} {
		checkManifestFails(t, []string{
			"--network-policy", "--api-authz-policy-file=" + policy, "--api-oidc-config-file=" + externalOIDC,
			"--network-policy-oidc-issuer=" + v,
		}, "--network-policy-oidc-issuer")
	}
}

// TestCA34ManifestAuthnNeedsPolicy: CA-34, --api-client-ca or
// --api-oidc-config-file without --api-authz-policy-file fails with no
// output and an error that names --api-authz-policy-file.
func TestCA34ManifestAuthnNeedsPolicy(t *testing.T) {
	dir := t.TempDir()
	oidc := writeTestFile(t, dir, "oidc.yaml", externalOIDCConfig)
	bad := writeTestFile(t, dir, "bad.yaml", "jwtProviders: []\n")
	for _, args := range [][]string{
		{"--api-client-ca=podidentity", "--api-tls=podcert"},
		{"--api-oidc-config-file=" + oidc},
		{"--api-oidc-config-file=" + bad},
		{"--api-client-ca=podidentity", "--api-tls=podcert", "--api-oidc-config-file=" + oidc},
	} {
		checkManifestFails(t, args, "--api-authz-policy-file")
	}
}

// TestCA50ManifestAuthTokensSecret: CA-50, --auth-tokens-secret mounts key
// tokens of the Secret read-only as a directory without subPath, so an update
// reaches the pod, and passes -auth-tokens-file next to -auth-token-file.
// Without the flag the pod has neither; with --insecure-no-auth, or empty,
// the command fails with no output.
func TestCA50ManifestAuthTokensSecret(t *testing.T) {
	pod := manifestDeployment(t, "--auth-tokens-secret= team-tokens ").Spec.Template.Spec
	checkPodInvariants(t, pod)
	args := pod.Containers[0].Args
	for _, want := range []string{
		"-auth-tokens-file=/var/run/secrets/ate-env-auth-tokens/tokens",
		"-auth-token-file=/var/run/secrets/ate-env-auth/token",
	} {
		if !slices.Contains(args, want) {
			t.Errorf("args %v lack %q", args, want)
		}
	}
	vol, mount := findVolume(pod, "ate-env-auth-tokens")
	if vol == nil || mount == nil {
		t.Fatalf("pod lacks the ate-env-auth-tokens volume or mount: %+v", pod.Volumes)
	}
	if mount.MountPath != "/var/run/secrets/ate-env-auth-tokens" || !mount.ReadOnly || mount.SubPath != "" {
		t.Errorf("mount %+v, want /var/run/secrets/ate-env-auth-tokens read-only without subPath", mount)
	}
	want := corev1.SecretVolumeSource{
		SecretName: "team-tokens",
		Items:      []corev1.KeyToPath{{Key: "tokens", Path: "tokens"}},
	}
	// A required Secret and key keep the pod from starting without them.
	if vol.Secret == nil || vol.Secret.SecretName != want.SecretName || !slices.Equal(vol.Secret.Items, want.Items) || vol.Secret.Optional != nil {
		t.Errorf("volume %+v, want Secret %+v", vol.VolumeSource, want)
	}

	// Next to the authorization policy, both render.
	policy := writeTestFile(t, t.TempDir(), "policy.yaml", "bindings:\n  - members: [token:alice]\n    atespaces: [team-a]\n")
	pod = manifestDeployment(t, "--auth-tokens-secret=team-tokens", "--api-authz-policy-file="+policy).Spec.Template.Spec
	checkPodInvariants(t, pod)
	for _, want := range []string{"-auth-tokens-file=/var/run/secrets/ate-env-auth-tokens/tokens", "-authz-policy-file="} {
		if !slices.ContainsFunc(pod.Containers[0].Args, func(a string) bool { return strings.HasPrefix(a, want) }) {
			t.Errorf("with a policy: args %v lack %q", pod.Containers[0].Args, want)
		}
	}

	pod = manifestDeployment(t).Spec.Template.Spec
	if vol, mount := findVolume(pod, "ate-env-auth-tokens"); vol != nil || mount != nil {
		t.Errorf("default pod has the ate-env-auth-tokens volume or mount: %+v", pod.Volumes)
	}
	for _, a := range pod.Containers[0].Args {
		if strings.HasPrefix(a, "-auth-tokens-file") {
			t.Errorf("default args %v carry %q", pod.Containers[0].Args, a)
		}
	}

	checkManifestFails(t, []string{"--auth-tokens-secret=team-tokens", "--insecure-no-auth"}, "--auth-tokens-secret", "--insecure-no-auth")
	checkManifestFails(t, []string{"--auth-tokens-secret=  "}, "--auth-tokens-secret")
}

// TestCA75ManifestPortCapabilitySecret: CA-75, --api-port-capability-secret
// mounts key keys.yaml of the Secret read-only as a directory without
// subPath, so a rotation reaches the pod, and passes
// -port-capability-key-file. Without the flag the pod has neither; empty, the
// command fails with no output.
func TestCA75ManifestPortCapabilitySecret(t *testing.T) {
	pod := manifestDeployment(t, "--api-port-capability-secret= team-portcap ").Spec.Template.Spec
	checkPodInvariants(t, pod)
	args := pod.Containers[0].Args
	for _, want := range []string{
		"-port-capability-key-file=/var/run/secrets/ate-env-port-capability/keys.yaml",
		"-auth-token-file=/var/run/secrets/ate-env-auth/token",
	} {
		if !slices.Contains(args, want) {
			t.Errorf("args %v lack %q", args, want)
		}
	}
	vol, mount := findVolume(pod, "ate-env-port-capability")
	if vol == nil || mount == nil {
		t.Fatalf("pod lacks the ate-env-port-capability volume or mount: %+v", pod.Volumes)
	}
	if mount.MountPath != "/var/run/secrets/ate-env-port-capability" || !mount.ReadOnly || mount.SubPath != "" {
		t.Errorf("mount %+v, want /var/run/secrets/ate-env-port-capability read-only without subPath", mount)
	}
	want := corev1.SecretVolumeSource{
		SecretName: "team-portcap",
		Items:      []corev1.KeyToPath{{Key: "keys.yaml", Path: "keys.yaml"}},
	}
	// A required Secret and key keep the pod from starting without them.
	if vol.Secret == nil || vol.Secret.SecretName != want.SecretName || !slices.Equal(vol.Secret.Items, want.Items) || vol.Secret.Optional != nil {
		t.Errorf("volume %+v, want Secret %+v", vol.VolumeSource, want)
	}

	// Next to the authorization policy and mTLS, all render.
	policy := writeTestFile(t, t.TempDir(), "policy.yaml", authnPolicy)
	pod = manifestDeployment(t, "--api-port-capability-secret=team-portcap", "--api-authz-policy-file="+policy, "--api-client-ca=podidentity").Spec.Template.Spec
	checkPodInvariants(t, pod)
	for _, want := range []string{"-port-capability-key-file=/var/run/secrets/ate-env-port-capability/keys.yaml", "-authz-policy-file=", "-tls-client-ca-file="} {
		if !slices.ContainsFunc(pod.Containers[0].Args, func(a string) bool { return strings.HasPrefix(a, want) }) {
			t.Errorf("with a policy and mTLS: args %v lack %q", pod.Containers[0].Args, want)
		}
	}

	pod = manifestDeployment(t).Spec.Template.Spec
	if vol, mount := findVolume(pod, "ate-env-port-capability"); vol != nil || mount != nil {
		t.Errorf("default pod has the ate-env-port-capability volume or mount: %+v", pod.Volumes)
	}
	for _, a := range pod.Containers[0].Args {
		if strings.HasPrefix(a, "-port-capability-key-file") {
			t.Errorf("default args %v carry %q", pod.Containers[0].Args, a)
		}
	}

	checkManifestFails(t, []string{"--api-port-capability-secret=  "}, "--api-port-capability-secret")
}

// TestCA75ManifestRefusesWithNoAuth: CA-75, --api-port-capability-secret with
// --insecure-no-auth fails with no output, in either order.
func TestCA75ManifestRefusesWithNoAuth(t *testing.T) {
	for _, args := range [][]string{
		{"--api-port-capability-secret=team-portcap", "--insecure-no-auth"},
		{"--insecure-no-auth", "--api-port-capability-secret=team-portcap"},
	} {
		checkManifestFails(t, args, "--api-port-capability-secret", "--insecure-no-auth")
	}
}

// TestCA75PortCapabilitySecretCommand: CA-75, "ate-env manifest
// port-capability-secret" prints a Secret whose keys.yaml holds one key of 32
// random bytes in standard base64 with padding, new on each run with a new
// id, in a file that ate-env-api loads at start.
func TestCA75PortCapabilitySecretCommand(t *testing.T) {
	run := func(args ...string) corev1.Secret {
		t.Helper()
		cmd := newManifestCommand()
		var buf bytes.Buffer
		cmd.SetOut(&buf)
		cmd.SetArgs(append([]string{"port-capability-secret"}, args...))
		if err := cmd.Execute(); err != nil {
			t.Fatal(err)
		}
		var s corev1.Secret
		if err := yaml.UnmarshalStrict(buf.Bytes(), &s); err != nil {
			t.Fatalf("%q: %v", buf.String(), err)
		}
		return s
	}
	type keyFile struct {
		Keys []struct {
			ID     string `json:"id"`
			Secret string `json:"secret"`
		} `json:"keys"`
	}
	key := func(s corev1.Secret) (id, secret string) {
		t.Helper()
		if len(s.StringData) != 1 || len(s.Data) != 0 {
			t.Fatalf("stringData %v data %v, want only keys.yaml", s.StringData, s.Data)
		}
		var f keyFile
		if err := yaml.UnmarshalStrict([]byte(s.StringData["keys.yaml"]), &f); err != nil {
			t.Fatalf("keys.yaml %q: %v", s.StringData["keys.yaml"], err)
		}
		if len(f.Keys) != 1 {
			t.Fatalf("keys.yaml %q: want one key", s.StringData["keys.yaml"])
		}
		b, err := base64.StdEncoding.Strict().DecodeString(f.Keys[0].Secret)
		if err != nil || len(b) != 32 || base64.StdEncoding.EncodeToString(b) != f.Keys[0].Secret {
			t.Errorf("secret %q: want 32 bytes in standard base64 with padding (err %v)", f.Keys[0].Secret, err)
		}
		// ate-env-api loads the file as printed (CA-65).
		p := writeTestFile(t, t.TempDir(), "keys.yaml", s.StringData["keys.yaml"])
		if _, err := apiservice.NewPortCapabilityKeysFromFile(p, t.Logf); err != nil {
			t.Errorf("ate-env-api refuses keys.yaml %q: %v", s.StringData["keys.yaml"], err)
		}
		return f.Keys[0].ID, f.Keys[0].Secret
	}
	a, b := run(), run("--namespace", "team-env", "--name", "team-portcap")
	if a.Kind != "Secret" || a.Type != corev1.SecretTypeOpaque {
		t.Errorf("kind %v type %v, want an Opaque Secret", a.Kind, a.Type)
	}
	if a.Name != "ate-env-api-port-capability" || a.Namespace != "ate-env" {
		t.Errorf("metadata %+v, want ate-env-api-port-capability in ate-env", a.ObjectMeta)
	}
	if b.Name != "team-portcap" || b.Namespace != "team-env" {
		t.Errorf("metadata %+v, want team-portcap in team-env", b.ObjectMeta)
	}
	// The two runs likely share a second: the id still differs, so the
	// keys of both fit in one file.
	idA, secretA := key(a)
	idB, secretB := key(b)
	if secretA == secretB {
		t.Error("two runs printed the same key")
	}
	if idA == idB {
		t.Errorf("two runs printed the same id %q", idA)
	}
	// k-YYYYMMDD-HHMMSS-<8 random hex> = 26 bytes (4 random bytes, under the 32-byte cap).
	const wantIDLen = len("k-20060102-150405-") + 8
	for _, id := range []string{idA, idB} {
		if len(id) != wantIDLen {
			t.Errorf("id %q has length %d, want %d", id, len(id), wantIDLen)
		}
	}
	for _, bad := range [][]string{{"--namespace="}, {"--namespace=  "}, {"--name="}, {"--name=  "}} {
		cmd := newManifestCommand()
		var out bytes.Buffer
		cmd.SetOut(&out)
		cmd.SetErr(io.Discard)
		cmd.SetArgs(append([]string{"port-capability-secret"}, bad...))
		if err := cmd.Execute(); err == nil {
			t.Errorf("port-capability-secret %v: want error", bad)
		}
		if strings.Contains(out.String(), "kind:") {
			t.Errorf("port-capability-secret %v: printed a Secret on error", bad)
		}
	}
}
