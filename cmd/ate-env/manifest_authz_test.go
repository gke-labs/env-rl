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
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/agent-substrate/env/internal/apiservice"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"
)

// manifestDocs holds decoded objects from a multi-document manifest stream.
type manifestDocs struct {
	cms   map[string]*corev1.ConfigMap
	dep   *appsv1.Deployment
	np    *networkingv1.NetworkPolicy
	order map[string]int
	kinds []string
}

// decodeManifestDocs splits a multi-document manifest, fails on duplicate
// Kind/Name entries, and returns its decoded ConfigMaps, Deployment,
// NetworkPolicy, document indices, and ordered Kinds.
func decodeManifestDocs(t *testing.T, out string) manifestDocs {
	t.Helper()
	res := manifestDocs{
		cms:   map[string]*corev1.ConfigMap{},
		order: map[string]int{},
	}
	for i, doc := range strings.Split(out, "\n---\n") {
		var meta struct {
			metav1.TypeMeta   `json:",inline"`
			metav1.ObjectMeta `json:"metadata"`
		}
		if err := yaml.Unmarshal([]byte(doc), &meta); err != nil {
			t.Fatalf("manifest document %d: %v\n%s", i, err, doc)
		}
		key := meta.Kind + "/" + meta.Name
		if prev, dup := res.order[key]; dup {
			t.Fatalf("duplicate manifest document %s at indices %d and %d", key, prev, i)
		}
		res.order[key] = i
		res.kinds = append(res.kinds, meta.Kind)
		switch meta.Kind {
		case "ConfigMap":
			cm := &corev1.ConfigMap{}
			if err := yaml.Unmarshal([]byte(doc), cm); err != nil {
				t.Fatal(err)
			}
			res.cms[cm.Name] = cm
		case "Deployment":
			dep := &appsv1.Deployment{}
			if err := yaml.Unmarshal([]byte(doc), dep); err != nil {
				t.Fatal(err)
			}
			res.dep = dep
		case "NetworkPolicy":
			np := &networkingv1.NetworkPolicy{}
			if err := yaml.Unmarshal([]byte(doc), np); err != nil {
				t.Fatal(err)
			}
			res.np = np
		}
	}
	return res
}

// encodeUTF16 encodes ASCII text s with a UTF-16 BOM (littleEndian=true for
// UTF-16 LE, false for UTF-16 BE).
func encodeUTF16(s string, littleEndian bool) []byte {
	out := make([]byte, 0, 2+2*len(s))
	if littleEndian {
		out = append(out, 0xff, 0xfe)
		for i := range len(s) {
			out = append(out, s[i], 0)
		}
	} else {
		out = append(out, 0xfe, 0xff)
		for i := range len(s) {
			out = append(out, 0, s[i])
		}
	}
	return out
}

// checkUniqueVolumesAndMounts checks that pod has no duplicate volume names or
// container mount paths.
func checkUniqueVolumesAndMounts(t *testing.T, pod corev1.PodSpec) {
	t.Helper()
	names := map[string]bool{}
	for _, v := range pod.Volumes {
		if names[v.Name] {
			t.Errorf("volume name %s used twice", v.Name)
		}
		names[v.Name] = true
	}
	for _, c := range pod.Containers {
		paths := map[string]bool{}
		for _, m := range c.VolumeMounts {
			if paths[m.MountPath] {
				t.Errorf("container %s uses mount path %s twice", c.Name, m.MountPath)
			}
			paths[m.MountPath] = true
		}
	}
}

// TestCA18ManifestAuthzPolicy checks CA-18: with --api-authz-policy-file, the
// manifest validates the file as CA-7 does, fails with no output when invalid
// or larger than a ConfigMap holds, renders it into a ConfigMap mounted
// read-only as a directory without subPath, puts no content-hash annotation on
// the pod, and passes -authz-policy-file to ate-env-api.
func TestCA18ManifestAuthzPolicy(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) string {
		t.Helper()
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	writeBytes := func(name string, content []byte) string {
		t.Helper()
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, content, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}

	// The file is carried verbatim, including comments and whitespace.
	const yamlPolicy = `# Per-caller authorization policy
bindings:
  - members:
      - oidc:cluster:system:serviceaccount:team-a:*
      - mtls:spiffe://cluster.local/ns/team-a/sa/trainer
    atespaces: [team-a]
  - members: [token:static]
    atespaces: [ate-env, team-a]
`
	policyPath := write("policy.yaml", yamlPolicy)

	t.Run("valid YAML", func(t *testing.T) {
		baseOut, err := runManifest(t, "--namespace=custom-ns")
		if err != nil {
			t.Fatalf("base manifest: %v", err)
		}
		baseDocs := decodeManifestDocs(t, baseOut)

		out, err := runManifest(t, "--namespace=custom-ns", "--api-authz-policy-file="+policyPath)
		if err != nil {
			t.Fatalf("manifest: %v", err)
		}
		docs := decodeManifestDocs(t, out)
		if len(docs.kinds) != len(baseDocs.kinds)+1 {
			t.Errorf("document kinds = %v (%d), want %d (base %v plus one ConfigMap)",
				docs.kinds, len(docs.kinds), len(baseDocs.kinds)+1, baseDocs.kinds)
		}
		for _, kind := range docs.kinds {
			switch kind {
			case "Role", "RoleBinding", "ClusterRole", "ClusterRoleBinding":
				t.Errorf("manifest adds RBAC object %s; --api-authz-policy-file must add none", kind)
			}
		}
		cm := docs.cms["ate-env-api-authz-policy"]
		dep := docs.dep
		if cm == nil || dep == nil {
			t.Fatalf("manifest has ConfigMap %v and Deployment %v, want both:\n%s", cm != nil, dep != nil, out)
		}
		if cm.APIVersion != "v1" || cm.Kind != "ConfigMap" {
			t.Errorf("ConfigMap TypeMeta = %s/%s, want v1/ConfigMap", cm.APIVersion, cm.Kind)
		}
		if docs.order["ConfigMap/ate-env-api-authz-policy"] >= docs.order["Deployment/ate-env-api"] {
			t.Errorf("ConfigMap doc %d must precede Deployment doc %d",
				docs.order["ConfigMap/ate-env-api-authz-policy"], docs.order["Deployment/ate-env-api"])
		}
		if cm.Namespace != "custom-ns" || dep.Namespace != "custom-ns" {
			t.Errorf("namespaces ConfigMap=%q Deployment=%q, want custom-ns", cm.Namespace, dep.Namespace)
		}
		if cm.Labels["app"] != apiName {
			t.Errorf("ConfigMap labels = %v, want app=%s", cm.Labels, apiName)
		}
		if len(cm.Data) != 1 || cm.Data["policy.yaml"] != yamlPolicy {
			t.Errorf("ConfigMap data = %q, want verbatim file under policy.yaml", cm.Data)
		}
		// The rendered ConfigMap content loads through ate-env-api's Authorizer.
		roundTrip := write("roundtrip.yaml", cm.Data["policy.yaml"])
		if _, err := apiservice.NewAuthorizer(roundTrip, nil); err != nil {
			t.Errorf("NewAuthorizer on rendered ConfigMap data: %v", err)
		}

		pod := dep.Spec.Template
		c := pod.Spec.Containers[0]
		if want := "-authz-policy-file=/etc/ate-env/authz-policy/policy.yaml"; !slices.Contains(c.Args, want) {
			t.Errorf("container args = %v, want %q", c.Args, want)
		}
		var mountFound bool
		for _, m := range c.VolumeMounts {
			if m.Name != "authz-policy" {
				continue
			}
			mountFound = true
			if m.MountPath != "/etc/ate-env/authz-policy" || !m.ReadOnly || m.SubPath != "" || m.SubPathExpr != "" {
				t.Errorf("mount = %+v, want /etc/ate-env/authz-policy read-only directory without subPath", m)
			}
		}
		if !mountFound {
			t.Errorf("volume mounts = %+v, want authz-policy mount", c.VolumeMounts)
		}
		var volFound bool
		for _, v := range pod.Spec.Volumes {
			if v.Name != "authz-policy" {
				continue
			}
			volFound = true
			if v.ConfigMap == nil || v.ConfigMap.Name != cm.Name || len(v.ConfigMap.Items) != 0 {
				t.Errorf("volume = %+v, want whole ConfigMap %s", v.VolumeSource, cm.Name)
			}
		}
		if !volFound {
			t.Errorf("volumes = %+v, want authz-policy volume", pod.Spec.Volumes)
		}
		// No content-hash pod annotation: ate-env-api reloads the policy on change.
		if len(pod.Annotations) != 0 {
			t.Errorf("pod annotations = %v, want none", pod.Annotations)
		}
		// No Kubernetes API token is added.
		if pod.Spec.AutomountServiceAccountToken == nil || *pod.Spec.AutomountServiceAccountToken {
			t.Error("the pod mounts the Kubernetes API token; the authz policy must not need it")
		}
		checkUniqueVolumesAndMounts(t, pod.Spec)
		checkRestrictedSecurityContext(t, pod.Spec)
		checkAPIMountsReadOnly(t, pod.Spec)
	})

	t.Run("no Deployment change on policy update and metrics annotations untouched", func(t *testing.T) {
		cfg1 := testManifestConfig()
		cfg1.authzPolicy = []byte("bindings:\n  - members: [token:static]\n    atespaces: [ate-env]\n")
		dep1 := buildAPIDeployment(cfg1)
		if len(dep1.Spec.Template.Annotations) != 0 {
			t.Errorf("annotations = %v, want none", dep1.Spec.Template.Annotations)
		}
		cfg2 := testManifestConfig()
		cfg2.authzPolicy = []byte("bindings:\n  - members: [token:static]\n    atespaces: ['*']\n")
		dep2 := buildAPIDeployment(cfg2)
		if !reflect.DeepEqual(dep1, dep2) {
			t.Errorf("Deployment changed when policy content changed; want identical Deployment so no pod rollout runs")
		}
		cfg2.metricsPort = 9090
		ann := buildAPIDeployment(cfg2).Spec.Template.Annotations
		if len(ann) != 3 || ann["prometheus.io/scrape"] != "true" {
			t.Errorf("annotations with --metrics-port = %v, want only prometheus.io scrape annotations", ann)
		}
	})

	t.Run("valid JSON, UTF-8 BOM and leading document marker round-trip", func(t *testing.T) {
		for name, content := range map[string]string{
			"JSON":        `{"bindings":[{"members":["token:static"],"atespaces":["ate-env"]}]}`,
			"UTF-8 BOM":   "\xef\xbb\xbfbindings:\n  - members: [token:static]\n    atespaces: [ate-env]\n",
			"leading ---": "---\nbindings:\n  - members: [token:static]\n    atespaces: [ate-env]\n",
		} {
			t.Run(name, func(t *testing.T) {
				out, err := runManifest(t, "--api-authz-policy-file="+write(name+".yaml", content))
				if err != nil {
					t.Fatalf("manifest with %s policy: %v", name, err)
				}
				docs := decodeManifestDocs(t, out)
				cm := docs.cms["ate-env-api-authz-policy"]
				if cm == nil || cm.Data["policy.yaml"] != content {
					t.Fatalf("ConfigMap = %+v, want verbatim %s policy under policy.yaml", cm, name)
				}
				rt := write("rt-"+name+".yaml", cm.Data["policy.yaml"])
				if _, err := apiservice.NewAuthorizer(rt, nil); err != nil {
					t.Errorf("NewAuthorizer on rendered %s ConfigMap data: %v", name, err)
				}
			})
		}
	})

	t.Run("ConfigMap 1 MiB boundary", func(t *testing.T) {
		const base = "bindings:\n  - members: [token:static]\n    atespaces: [ate-env]\n"
		maxFileBytes := 1<<20 - len("policy.yaml")
		atLimit := base + strings.Repeat(" ", maxFileBytes-len(base))
		overLimit := atLimit + " "
		overRawMiB := base + strings.Repeat(" ", (1<<20)+100-len(base))
		out, err := runManifest(t, "--api-authz-policy-file="+write("at-limit.yaml", atLimit))
		if err != nil || !strings.Contains(out, "ate-env-api-authz-policy") {
			t.Errorf("at exact 1 MiB limit (%d file bytes): err = %v, want ConfigMap in output (len=%d)", maxFileBytes, err, len(out))
		}
		out, err = runManifest(t, "--api-authz-policy-file="+write("over-limit.yaml", overLimit))
		if err == nil || !strings.Contains(err.Error(), "--api-authz-policy-file") ||
			!strings.Contains(err.Error(), "1 MiB") ||
			!strings.Contains(err.Error(), `1048577 bytes with key "policy.yaml"`) {
			t.Errorf("over 1 MiB limit: err = %v, want flag name, 1 MiB and byte count with key", err)
		}
		if strings.Contains(out, "apiVersion:") || strings.Contains(out, "kind:") {
			t.Errorf("over 1 MiB limit printed a manifest:\n%s", out)
		}
		out, err = runManifest(t, "--api-authz-policy-file="+write("over-raw-mib.yaml", overRawMiB))
		if err == nil || !strings.Contains(err.Error(), "--api-authz-policy-file") ||
			!strings.Contains(err.Error(), "1048676 bytes, exceeds 1048576 bytes (1 MiB)") {
			t.Errorf("over raw 1 MiB limit: err = %v, want flag name, file size and exceeds 1048576 bytes (1 MiB)", err)
		}
		if strings.Contains(out, "apiVersion:") || strings.Contains(out, "kind:") {
			t.Errorf("over raw 1 MiB limit printed a manifest:\n%s", out)
		}
	})

	t.Run("invalid files fail with no output", func(t *testing.T) {
		const validASCII = "bindings:\n  - members: [token:static]\n    atespaces: [ate-env]\n"
		cases := map[string]struct {
			flag  string
			wants []string
		}{
			"empty flag":           {"--api-authz-policy-file=", []string{"is empty"}},
			"missing file":         {"--api-authz-policy-file=" + filepath.Join(dir, "nope.yaml"), []string{"no such file"}},
			"directory path":       {"--api-authz-policy-file=" + dir, []string{"is a directory"}},
			"empty file":           {"--api-authz-policy-file=" + write("empty.yaml", ""), []string{"no bindings"}},
			"invalid UTF-8":        {"--api-authz-policy-file=" + write("nonutf8.yaml", "# \xff\n"+validASCII), []string{"UTF-8"}},
			"UTF-16 LE BOM":        {"--api-authz-policy-file=" + writeBytes("utf16le.yaml", encodeUTF16(validASCII, true)), []string{"UTF-8"}},
			"UTF-16 BE BOM":        {"--api-authz-policy-file=" + writeBytes("utf16be.yaml", encodeUTF16(validASCII, false)), []string{"UTF-8"}},
			"bad YAML":             {"--api-authz-policy-file=" + write("bad.yaml", "bindings: ["), nil},
			"multi YAML doc":       {"--api-authz-policy-file=" + write("multi.yaml", "bindings: [{members: [token:static], atespaces: [a]}]\n---\nbindings: [{members: [token:static], atespaces: [b]}]\n"), []string{"more than one YAML document"}},
			"unknown top field":    {"--api-authz-policy-file=" + write("unknown-top.yaml", "bindings: [{members: [token:static], atespaces: [a]}]\nextra: true\n"), []string{"unknown field"}},
			"unknown nested field": {"--api-authz-policy-file=" + write("unknown-nested.yaml", "bindings: [{members: [token:static], atespaces: [a], role: editor}]\n"), []string{"unknown field"}},
			"wrong case field":     {"--api-authz-policy-file=" + write("wrong-case.yaml", "Bindings: [{members: [token:static], atespaces: [a]}]\n"), []string{"unknown field"}},
			"no bindings":          {"--api-authz-policy-file=" + write("empty-bindings.yaml", "bindings: []\n"), []string{"no bindings"}},
			"empty members":        {"--api-authz-policy-file=" + write("empty-members.yaml", "bindings: [{members: [], atespaces: [a]}]\n"), []string{"no members"}},
			"empty atespaces":      {"--api-authz-policy-file=" + write("empty-atespaces.yaml", "bindings: [{members: [token:static], atespaces: []}]\n"), []string{"no atespaces"}},
			"unknown member":       {"--api-authz-policy-file=" + write("bad-member.yaml", "bindings: [{members: ['user:alice'], atespaces: [a]}]\n"), []string{"token:static"}},
			"empty mtls":           {"--api-authz-policy-file=" + write("empty-mtls.yaml", "bindings: [{members: ['mtls:'], atespaces: [a]}]\n"), []string{"spiffe://"}},
			"mtls non-spiffe":      {"--api-authz-policy-file=" + write("mtls-foo.yaml", "bindings: [{members: ['mtls:foo'], atespaces: [a]}]\n"), []string{"spiffe://"}},
			"mtls mid star":        {"--api-authz-policy-file=" + write("mtls-star.yaml", "bindings: [{members: ['mtls:spiffe://c/a*b'], atespaces: [a]}]\n"), []string{"last character"}},
			"empty oidc":           {"--api-authz-policy-file=" + write("empty-oidc.yaml", "bindings: [{members: ['oidc:'], atespaces: [a]}]\n"), []string{"oidc:<provider>:<sub>"}},
			"oidc bare star":       {"--api-authz-policy-file=" + write("oidc-star.yaml", "bindings: [{members: ['oidc:*'], atespaces: [a]}]\n"), []string{"oidc:<provider>:<sub>"}},
			"oidc empty provider":  {"--api-authz-policy-file=" + write("oidc-empty-prov.yaml", "bindings: [{members: ['oidc::*'], atespaces: [a]}]\n"), []string{"oidc:<provider>:<sub>"}},
			"oidc unanchored star": {"--api-authz-policy-file=" + write("oidc-bad-star.yaml", "bindings: [{members: ['oidc:c:team-a*'], atespaces: [a]}]\n"), []string{"last character"}},
			"invalid atespace":     {"--api-authz-policy-file=" + write("bad-space.yaml", "bindings: [{members: [token:static], atespaces: ['Bad_Space']}]\n"), []string{"DNS label"}},
		}
		for name, tc := range cases {
			t.Run(name, func(t *testing.T) {
				out, err := runManifest(t, tc.flag)
				if err == nil || !strings.Contains(err.Error(), "--api-authz-policy-file") {
					t.Fatalf("err = %v, want one naming --api-authz-policy-file", err)
				}
				for _, want := range tc.wants {
					if !strings.Contains(err.Error(), want) {
						t.Errorf("err = %v, want substring %q", err, want)
					}
				}
				// The test's writer also gets the usage text of a failed standalone command.
				if strings.Contains(out, "apiVersion:") || strings.Contains(out, "kind:") {
					t.Errorf("command printed a manifest, want none:\n%s", out)
				}
			})
		}

		// Through the root command (which silences usage), stdout is completely empty on failure.
		rootArgs := []string{
			"manifest",
			"--api-image=example.com/api@sha256:cccc",
			"--worker-image=example.com/worker@sha256:bbbb",
			"--api-authz-policy-file=" + write("root-bad.yaml", "bindings: []\n"),
		}
		root := newRootCommand(rootArgs, nil)
		var stdout bytes.Buffer
		root.SetOut(&stdout)
		root.SetErr(io.Discard)
		root.SetArgs(rootArgs)
		if err := root.Execute(); err == nil {
			t.Fatal("root manifest with invalid policy: want error, got nil")
		}
		if stdout.Len() != 0 {
			t.Errorf("root manifest stdout on invalid policy = %q, want empty", stdout.String())
		}
	})

	t.Run("omitted renders nothing", func(t *testing.T) {
		out, err := runManifest(t)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range []string{"authz-policy", "kind: ConfigMap"} {
			if strings.Contains(out, s) {
				t.Errorf("manifest without --api-authz-policy-file contains %q:\n%s", s, out)
			}
		}
	})

	t.Run("compatible with api-tls, network-policy, default-egress-policy, insecure-no-auth and atespace flags", func(t *testing.T) {
		egressPath := write("egress.json", `{"rules": [{"tls_passthrough": {"hostnames": ["pypi.org"], "ports": {"numbers": [443]}}}]}`)

		// With --api-tls=podcert and --api-tls=secret.
		for name, tlsFlags := range map[string][]string{
			"podcert": {"--api-tls=podcert"},
			"secret":  {"--api-tls=secret", "--api-tls-secret=api-cert"},
		} {
			t.Run("tls-"+name, func(t *testing.T) {
				args := append(slices.Clone(tlsFlags), "--api-authz-policy-file="+policyPath)
				dep := manifestDeployment(t, args...)
				pod := dep.Spec.Template.Spec
				c := pod.Containers[0]
				if !slices.Contains(c.Args, "-authz-policy-file=/etc/ate-env/authz-policy/policy.yaml") {
					t.Errorf("args %v lack -authz-policy-file", c.Args)
				}
				if p := c.ReadinessProbe; p == nil || p.HTTPGet == nil || p.HTTPGet.Scheme != corev1.URISchemeHTTPS {
					t.Errorf("readiness probe = %+v, want HTTPS", p)
				}
				if len(dep.Spec.Template.Annotations) != 0 {
					t.Errorf("pod annotations = %v, want none", dep.Spec.Template.Annotations)
				}
				checkUniqueVolumesAndMounts(t, pod)
				checkRestrictedSecurityContext(t, pod)
				checkAPIMountsReadOnly(t, pod)
			})
		}

		// With --network-policy: the policy adds no network traffic, so the
		// NetworkPolicy spec matches the default --network-policy.
		baseNP := manifestNetworkPolicy(t)
		out, err := runManifest(t, "--network-policy", "--api-authz-policy-file="+policyPath)
		if err != nil {
			t.Fatalf("manifest --network-policy --api-authz-policy-file: %v", err)
		}
		docs := decodeManifestDocs(t, out)
		if docs.cms["ate-env-api-authz-policy"] == nil {
			t.Error("missing ate-env-api-authz-policy ConfigMap with --network-policy")
		}
		if docs.np == nil {
			t.Fatal("missing NetworkPolicy")
		}
		if !reflect.DeepEqual(docs.np.Spec, baseNP.Spec) {
			t.Errorf("NetworkPolicy spec with --api-authz-policy-file = %+v, want %+v", docs.np.Spec, baseNP.Spec)
		}

		// With --default-egress-policy-file: both ConfigMaps and mounts coexist,
		// and only the egress policy adds a hash annotation.
		out, err = runManifest(t, "--default-egress-policy-file="+egressPath, "--api-authz-policy-file="+policyPath)
		if err != nil {
			t.Fatalf("manifest with both policies: %v", err)
		}
		docs = decodeManifestDocs(t, out)
		if docs.cms["ate-env-api-default-egress-policy"] == nil || docs.cms["ate-env-api-authz-policy"] == nil {
			t.Fatalf("ConfigMaps = %v, want both default-egress-policy and authz-policy", docs.cms)
		}
		checkUniqueVolumesAndMounts(t, docs.dep.Spec.Template.Spec)
		checkRestrictedSecurityContext(t, docs.dep.Spec.Template.Spec)
		checkAPIMountsReadOnly(t, docs.dep.Spec.Template.Spec)
		if ann := docs.dep.Spec.Template.Annotations; len(ann) != 1 || ann[defaultEgressPolicyHashAnnotation] == "" {
			t.Errorf("annotations = %v, want only %s", ann, defaultEgressPolicyHashAnnotation)
		}

		// With --insecure-no-auth (anonymous principal) and widened atespace flags.
		anonPath := write("anon.yaml", "bindings:\n  - members: [anonymous]\n    atespaces: [ate-env, team-a]\n")
		args := apiArgs(t,
			"--insecure-no-auth",
			"--api-authz-policy-file="+anonPath,
			"--list-environments-atespaces=ate-env,team-a",
			"--port-proxy-atespaces=ate-env,team-a",
		)
		for _, want := range []string{
			"-insecure-no-auth",
			"-authz-policy-file=/etc/ate-env/authz-policy/policy.yaml",
			"-list-environments-atespaces=ate-env,team-a",
			"-port-proxy-atespaces=ate-env,team-a",
		} {
			if !slices.Contains(args, want) {
				t.Errorf("args %v lack %q", args, want)
			}
		}
	})

	t.Run("insecure-no-auth without anonymous writes stderr note", func(t *testing.T) {
		anonPath := write("with-anon.yaml", "bindings:\n  - members: [token:static]\n    atespaces: [ate-env]\n  - members: [anonymous]\n    atespaces: [team-a]\n")
		for name, tc := range map[string]struct {
			extra    []string
			wantNote bool
		}{
			"insecure-no-auth without anonymous": {[]string{"--insecure-no-auth", "--api-authz-policy-file=" + policyPath}, true},
			"insecure-no-auth with anonymous":    {[]string{"--insecure-no-auth", "--api-authz-policy-file=" + anonPath}, false},
			"token auth without anonymous":       {[]string{"--api-authz-policy-file=" + policyPath}, false},
			"insecure-no-auth without policy":    {[]string{"--insecure-no-auth"}, false},
		} {
			t.Run(name, func(t *testing.T) {
				cmd := newManifestCommand()
				var stdout, stderr bytes.Buffer
				cmd.SetOut(&stdout)
				cmd.SetErr(&stderr)
				args := append([]string{
					"--api-image=example.com/api@sha256:cccc",
					"--worker-image=example.com/worker@sha256:bbbb",
				}, tc.extra...)
				cmd.SetArgs(args)
				if err := cmd.Execute(); err != nil {
					t.Fatal(err)
				}
				hasNote := strings.Contains(stderr.String(), "PermissionDenied") &&
					strings.Contains(stderr.String(), "does not bind anonymous")
				if hasNote != tc.wantNote {
					t.Errorf("stderr note = %v, want %v:\n%s", hasNote, tc.wantNote, stderr.String())
				}
				if strings.Contains(stdout.String(), "PermissionDenied") || strings.Contains(stdout.String(), "note:") {
					t.Errorf("stdout contains stderr note:\n%s", stdout.String())
				}
				decodeManifestDocs(t, stdout.String())
			})
		}
	})
}
