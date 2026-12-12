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
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
)

// apiArgs runs "ate-env manifest" with extra and returns the args of the
// ate-env-api container.
func apiArgs(t *testing.T, extra ...string) []string {
	t.Helper()
	return manifestDeployment(t, extra...).Spec.Template.Spec.Containers[0].Args
}

// checkAPITLS checks that dep passes cert and key to the TLS flags, mounts
// volume read-only at mountPath without subPath, keeps the restricted
// securityContext and probes /healthz over HTTPS. It returns the volume.
func checkAPITLS(t *testing.T, extra []string, cert, key, volume, mountPath string) corev1.Volume {
	t.Helper()
	dep := manifestDeployment(t, extra...)
	pod := dep.Spec.Template.Spec
	c := pod.Containers[0]
	for _, want := range []string{"-tls-cert-file=" + cert, "-tls-key-file=" + key} {
		if !slices.Contains(c.Args, want) {
			t.Errorf("args %v lack %q", c.Args, want)
		}
	}
	if slices.Contains(c.Args, "-insecure-plaintext") {
		t.Errorf("args %v render -insecure-plaintext with TLS", c.Args)
	}
	var mounted bool
	for _, m := range c.VolumeMounts {
		if m.Name != volume {
			continue
		}
		mounted = true
		if m.MountPath != mountPath || !m.ReadOnly || m.SubPath != "" {
			t.Errorf("mount %+v, want %s read-only without subPath", m, mountPath)
		}
	}
	if !mounted {
		t.Errorf("mounts %+v lack %s", c.VolumeMounts, volume)
	}
	names, paths := map[string]bool{}, map[string]bool{}
	for _, v := range pod.Volumes {
		if names[v.Name] {
			t.Errorf("volume name %s used twice", v.Name)
		}
		names[v.Name] = true
	}
	for _, m := range c.VolumeMounts {
		if paths[m.MountPath] {
			t.Errorf("mount path %s used twice", m.MountPath)
		}
		paths[m.MountPath] = true
	}
	checkRestrictedSecurityContext(t, pod)
	if p := c.ReadinessProbe; p == nil || p.HTTPGet == nil || p.HTTPGet.Scheme != corev1.URISchemeHTTPS || p.HTTPGet.Path != "/healthz" {
		t.Errorf("readiness probe %+v, want HTTPS GET /healthz", p)
	}
	for _, v := range pod.Volumes {
		if v.Name == volume {
			return v
		}
	}
	t.Fatalf("volumes %+v lack %s", pod.Volumes, volume)
	return corev1.Volume{}
}

// TestCA16ManifestAPITLSPodcert: CA-16, --api-tls=podcert projects a
// servicedns PodCertificate and passes the bundle to both TLS flags.
func TestCA16ManifestAPITLSPodcert(t *testing.T) {
	v := checkAPITLS(t, []string{"--api-tls=podcert"}, apiTLSCredentialBundlePath, apiTLSCredentialBundlePath,
		"servicedns-cert", "/run/servicedns.podcert.ate.dev")
	if v.Projected == nil || len(v.Projected.Sources) != 1 || v.Projected.Sources[0].PodCertificate == nil {
		t.Fatalf("volume %+v, want one PodCertificate projection", v.VolumeSource)
	}
	pc := v.Projected.Sources[0].PodCertificate
	if pc.SignerName != "servicedns.podcert.ate.dev/identity" || pc.KeyType != "ECDSAP256" || pc.CredentialBundlePath != "credential-bundle.pem" {
		t.Errorf("PodCertificate %+v, want the servicedns signer, ECDSAP256 and credential-bundle.pem", pc)
	}
}

// TestCA16ManifestAPITLSSecret: CA-16, --api-tls=secret mounts the
// kubernetes.io/tls Secret and passes tls.crt and tls.key.
func TestCA16ManifestAPITLSSecret(t *testing.T) {
	v := checkAPITLS(t, []string{"--api-tls=secret", "--api-tls-secret= api-cert "},
		"/var/run/secrets/ate-env-tls/tls.crt", "/var/run/secrets/ate-env-tls/tls.key",
		"ate-env-tls", "/var/run/secrets/ate-env-tls")
	if v.Secret == nil || v.Secret.SecretName != "api-cert" || len(v.Secret.Items) != 0 {
		t.Errorf("volume %+v, want the whole Secret api-cert", v.VolumeSource)
	}
}

// TestCA16ManifestAPITLSOff: CA-16, --api-tls=off renders
// -insecure-plaintext, no TLS flag or mount and an HTTP probe, also with
// --api-router-tls=false.
func TestCA16ManifestAPITLSOff(t *testing.T) {
	for name, extra := range map[string][]string{
		"--api-tls=off":          {"--api-tls=off"},
		"--api-router-tls=false": {"--api-tls=off", "--api-router-tls=false"},
	} {
		t.Run(name, func(t *testing.T) {
			c := manifestDeployment(t, extra...).Spec.Template.Spec.Containers[0]
			if !slices.Contains(c.Args, "-insecure-plaintext") {
				t.Errorf("args %v lack -insecure-plaintext", c.Args)
			}
			for _, a := range c.Args {
				if strings.HasPrefix(a, "-tls-") {
					t.Errorf("args %v render %s with TLS off", c.Args, a)
				}
			}
			for _, m := range c.VolumeMounts {
				if m.Name == "servicedns-cert" || m.Name == "ate-env-tls" {
					t.Errorf("mount %s present with TLS off", m.Name)
				}
			}
			if p := c.ReadinessProbe; p == nil || p.HTTPGet == nil || p.HTTPGet.Scheme != corev1.URISchemeHTTP {
				t.Errorf("readiness probe %+v, want HTTP", p)
			}
		})
	}
}

// TestCA22ManifestDefaultAPITLS: CA-22, "ate-env manifest" without --api-tls
// renders what --api-tls=podcert renders.
func TestCA22ManifestDefaultAPITLS(t *testing.T) {
	for name, extra := range map[string][]string{
		"defaults":               nil,
		"--insecure-no-auth":     {"--insecure-no-auth"},
		"--environment-metadata": {"--environment-metadata"},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := runManifest(t, extra...)
			if err != nil {
				t.Fatal(err)
			}
			want, err := runManifest(t, append([]string{"--api-tls=podcert"}, extra...)...)
			if err != nil {
				t.Fatal(err)
			}
			if got != want {
				t.Errorf("manifest without --api-tls differs from --api-tls=podcert:\n%s\nwant:\n%s", got, want)
			}
		})
	}
	checkAPITLS(t, nil, apiTLSCredentialBundlePath, apiTLSCredentialBundlePath, "servicedns-cert", "/run/servicedns.podcert.ate.dev")
}

// TestCA43ManifestRouterTLSFalseNeedsExplicitAPITLS: CA-43, with
// --api-router-tls=false and no --api-tls, "ate-env manifest" fails with no
// output and an error that names --api-tls=off (and --api-tls=secret).
func TestCA43ManifestRouterTLSFalseNeedsExplicitAPITLS(t *testing.T) {
	checkManifestFails(t, []string{"--api-router-tls=false"}, "--api-router-tls", "--api-tls=off", "--api-tls=secret")
}

// TestCA22ManifestPortProxyHostSuffixStderrNote checks that combining
// --port-proxy-host-suffix with the default --api-tls=podcert writes a note
// to stderr (and not stdout), while --api-tls=secret and --api-tls=off do not.
func TestCA22ManifestPortProxyHostSuffixStderrNote(t *testing.T) {
	const wantNote = "--port-proxy-host-suffix ports.example with --api-tls=podcert"
	for _, tc := range []struct {
		name     string
		extra    []string
		wantNote bool
	}{
		{name: "default podcert", extra: []string{"--port-proxy-host-suffix=ports.example"}, wantNote: true},
		{name: "secret", extra: []string{"--port-proxy-host-suffix=ports.example", "--api-tls=secret", "--api-tls-secret=api-cert"}, wantNote: false},
		{name: "off", extra: []string{"--port-proxy-host-suffix=ports.example", "--api-tls=off"}, wantNote: false},
		{name: "no suffix", extra: nil, wantNote: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := newManifestCommand()
			var stdout, stderr bytes.Buffer
			cmd.SetOut(&stdout)
			cmd.SetErr(&stderr)
			args := append([]string{"--api-image=example.com/api@sha256:cccc", "--worker-image=example.com/worker@sha256:bbbb"}, tc.extra...)
			cmd.SetArgs(args)
			if err := cmd.Execute(); err != nil {
				t.Fatal(err)
			}
			if got := strings.Contains(stderr.String(), wantNote); got != tc.wantNote {
				t.Errorf("stderr has note = %v, want %v:\n%s", got, tc.wantNote, stderr.String())
			}
			if strings.Contains(stdout.String(), "note:") {
				t.Errorf("stdout contains a note:\n%s", stdout.String())
			}
		})
	}
}

// TestCA16ManifestAPITLSErrors: CA-16, a TLS source the deployment cannot
// serve fails with no output.
func TestCA16ManifestAPITLSErrors(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"--api-tls=podcert", "--api-router-tls=false"}, "--api-router-tls"},
		{[]string{"--api-tls=secret"}, "--api-tls-secret"},
		{[]string{"--api-tls=secret", "--api-tls-secret=  "}, "--api-tls-secret"},
		{[]string{"--api-tls=on"}, "want off, podcert or secret"},
		{[]string{"--api-tls-secret=api-cert"}, "needs --api-tls=secret"},
		{[]string{"--api-tls=podcert", "--api-tls-secret=api-cert"}, "needs --api-tls=secret"},
	} {
		out, err := runManifest(t, tc.args...)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%v: err %v, want one naming %q", tc.args, err, tc.want)
		}
		// The test's writer also gets the usage text of a failed command.
		if strings.Contains(out, "apiVersion:") || strings.Contains(out, "kind:") {
			t.Errorf("%v: the command printed a manifest, want none:\n%s", tc.args, out)
		}
	}
}
