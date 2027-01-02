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
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/intstr"
	"pgregory.net/rapid"
	"sigs.k8s.io/yaml"
)

// mh18Fixtures are valid input files for the flags of "ate-env manifest"
// that read one.
type mh18Fixtures struct {
	authz, oidcExternal, oidcDiscovery, oidcMixed, egress string
}

func writeMH18Fixtures(t *testing.T) mh18Fixtures {
	t.Helper()
	dir := t.TempDir()
	return mh18Fixtures{
		authz:         writeTestFile(t, dir, "policy.yaml", authnPolicy),
		oidcExternal:  writeTestFile(t, dir, "oidc-external.yaml", externalOIDCConfig),
		oidcDiscovery: writeTestFile(t, dir, "oidc-discovery.yaml", discoveryOIDCConfig),
		oidcMixed: writeTestFile(t, dir, "oidc-mixed.yaml", discoveryOIDCConfig+`  - name: google
    issuer: https://accounts.google.com
    audiences: [https://ate-env-api.example.com]
`),
		egress: writeTestFile(t, dir, "egress.json",
			`{"rules": [{"tls_passthrough": {"hostnames": ["pypi.org"], "ports": {"numbers": [443]}}}]}`),
	}
}

// mh18Peers are valid values of --network-policy-kube-api and
// --network-policy-oidc-issuer.
var mh18Peers = []string{"10.0.0.2:443", "172.18.0.2:6443", "10.0.0.0/24:443", "[fd00::1]:443", "[fd00::/64]:6443", "203.0.113.10:443"}

// mh18OTLPEndpoints are --otlp-endpoint values that name a port, as
// --network-policy needs.
var mh18OTLPEndpoints = []string{"http://collector.ns:4317", "collector.ns:4317", "https://otel.example.com:443", "dns:///collector.ns:4317"}

// mh18Run runs "ate-env manifest" with args and returns stdout.
func mh18Run(args []string) (string, error) {
	cmd := newManifestCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(io.Discard)
	cmd.SetArgs(args)
	err := cmd.Execute()
	return out.String(), err
}

// mh18Seconds draws a duration of whole seconds in [lo, hi].
func mh18Seconds(t *rapid.T, lo, hi int64, label string) time.Duration {
	return time.Duration(rapid.Int64Range(lo, hi).Draw(t, label)) * time.Second
}

// mh18PeerFlag draws one to three peers for flag, comma-separated or
// repeated.
func mh18PeerFlag(t *rapid.T, flag string) []string {
	peers := rapid.SliceOfN(rapid.SampledFrom(mh18Peers), 1, 3).Draw(t, flag)
	if rapid.Bool().Draw(t, flag+"-comma") {
		return []string{"--" + flag + "=" + strings.Join(peers, ",")}
	}
	var out []string
	for _, p := range peers {
		out = append(out, "--"+flag+"="+p)
	}
	return out
}

// drawManifestArgs draws flags that "ate-env manifest" accepts. It returns
// them and whether they include --network-policy.
func drawManifestArgs(t *rapid.T, fx mh18Fixtures) ([]string, bool) {
	workerImageFlag := rapid.SampledFrom([]string{"--worker-image", "--ateom-image"}).Draw(t, "worker-image-flag")
	args := []string{"--api-image=example.com/api@sha256:cccc", workerImageFlag + "=example.com/worker@sha256:bbbb"}
	add := func(a ...string) { args = append(args, a...) }
	maybe := func(label string) bool { return rapid.Bool().Draw(t, label) }

	if maybe("namespace") {
		add("--namespace=" + rapid.SampledFrom([]string{"ate-env", "team-a", "x"}).Draw(t, "namespace-value"))
	}
	if maybe("template") {
		add("--template=tmpl-a")
	}
	if maybe("workerpool") {
		add("--workerpool=pool-a")
	}
	if maybe("replicas") {
		add(fmt.Sprintf("--replicas=%d", rapid.IntRange(0, 10).Draw(t, "replicas-value")))
	}
	if maybe("domains") {
		add(fmt.Sprintf("--domains=%d", rapid.IntRange(1, 4).Draw(t, "domains-value")))
	}
	if maybe("node-selector") {
		add("--node-selector=pool=gpu")
	}
	if maybe("api-replicas") {
		add(fmt.Sprintf("--api-replicas=%d", rapid.IntRange(1, 3).Draw(t, "api-replicas-value")))
	}
	apiPort := 7777
	if maybe("api-port") {
		apiPort = rapid.IntRange(1, 65535).Draw(t, "api-port-value")
		add(fmt.Sprintf("--api-port=%d", apiPort))
	}
	if maybe("metrics-port") {
		metricsPort := rapid.IntRange(1, 65535).Draw(t, "metrics-port-value")
		if metricsPort == apiPort {
			metricsPort = apiPort%65535 + 1
		}
		add(fmt.Sprintf("--metrics-port=%d", metricsPort))
		if maybe("pod-monitoring") {
			add("--pod-monitoring")
		}
	}

	// Authentication and TLS.
	auth := rapid.SampledFrom([]string{"default", "named", "insecure"}).Draw(t, "auth")
	insecure := auth == "insecure"
	switch auth {
	case "named":
		add("--auth-token-secret=my-token")
	case "insecure":
		add("--insecure-no-auth")
	}
	if !insecure {
		if maybe("auth-tokens-secret") {
			add("--auth-tokens-secret=ate-env-tokens")
		}
		if maybe("api-port-capability-secret") {
			add("--api-port-capability-secret=ate-env-port-keys")
		}
	}
	routerTLS := true
	if maybe("set-api-router-tls") {
		routerTLS = rapid.Bool().Draw(t, "api-router-tls")
		add(fmt.Sprintf("--api-router-tls=%t", routerTLS))
	}
	tlsChoices := []string{"", "podcert", "secret", "off"}
	if !routerTLS {
		tlsChoices = []string{"secret", "off"}
	}
	apiTLS := rapid.SampledFrom(tlsChoices).Draw(t, "api-tls")
	if apiTLS != "" {
		add("--api-tls=" + apiTLS)
	}
	if apiTLS == "secret" {
		add("--api-tls-secret=ate-env-api-tls")
	}
	oidc := "none"
	if maybe("api-authz-policy-file") {
		add("--api-authz-policy-file=" + fx.authz)
		if !insecure {
			if apiTLS != "off" && maybe("api-client-ca") {
				add("--api-client-ca=podidentity")
			}
			oidc = rapid.SampledFrom([]string{"none", "external", "discovery", "mixed"}).Draw(t, "oidc")
			switch oidc {
			case "external":
				add("--api-oidc-config-file=" + fx.oidcExternal)
			case "discovery":
				add("--api-oidc-config-file=" + fx.oidcDiscovery)
			case "mixed":
				add("--api-oidc-config-file=" + fx.oidcMixed)
			}
		}
	}

	// Server tuning.
	if maybe("list-environments-atespaces") {
		add("--list-environments-atespaces=" + rapid.SampledFrom([]string{"ate-env", "a,b", "*"}).Draw(t, "list-value"))
	}
	if maybe("egress-policy-cache-ttl") {
		add("--egress-policy-cache-ttl=" + mh18Seconds(t, 0, 120, "ttl-value").String())
	}
	if maybe("router-pool-size") {
		add(fmt.Sprintf("--router-pool-size=%d", rapid.IntRange(0, 8).Draw(t, "pool-value")))
	}
	if maybe("set-reactive-wake") {
		add(fmt.Sprintf("--reactive-wake=%t", rapid.Bool().Draw(t, "reactive-wake")))
	}
	if maybe("wake-no-capacity-grace") {
		add("--wake-no-capacity-grace=" + mh18Seconds(t, 0, 600, "grace-value").String())
	}
	if maybe("api-derived-templates-per-atespace") {
		add(fmt.Sprintf("--api-derived-templates-per-atespace=%d", rapid.IntRange(0, 100).Draw(t, "derived-value")))
	}
	if maybe("max-snapshots-per-atespace") {
		add(fmt.Sprintf("--max-snapshots-per-atespace=%d", rapid.IntRange(0, 100).Draw(t, "snapshots-value")))
	}
	envMetadata := maybe("environment-metadata")
	if envMetadata {
		add("--environment-metadata")
		if maybe("api-template-gc-idle") {
			add("--api-template-gc-idle=" + mh18Seconds(t, 3600, 7*86400, "gc-idle-value").String())
			if maybe("api-template-gc-failed-idle") {
				add("--api-template-gc-failed-idle=" + mh18Seconds(t, 1200, 86400, "gc-failed-value").String())
			}
			if maybe("api-template-gc-dry-run") {
				add("--api-template-gc-dry-run")
			}
		}
	}
	if maybe("default-egress-policy-file") {
		add("--default-egress-policy-file=" + fx.egress)
	}
	if maybe("port-proxy-atespaces") {
		add("--port-proxy-atespaces=" + rapid.SampledFrom([]string{"ate-env", "a,b", "*"}).Draw(t, "proxy-value"))
	}
	if maybe("port-proxy-host-suffix") {
		add("--port-proxy-host-suffix=envs.example.com")
	}
	if maybe("api-allowed-hosts") {
		add("--api-allowed-hosts=" + rapid.SampledFrom([]string{"lb.internal.example", "*.corp.example"}).Draw(t, "hosts-value"))
	}

	// Telemetry.
	if maybe("enable-tracing") {
		add("--enable-tracing")
	}
	if maybe("otlp-endpoint") {
		add("--otlp-endpoint=" + rapid.SampledFrom(mh18OTLPEndpoints).Draw(t, "otlp-value"))
	}
	if maybe("otlp-insecure") {
		add("--otlp-insecure")
	}

	// NetworkPolicy, which needs --api-router-tls.
	networkPolicy := routerTLS && maybe("network-policy")
	if networkPolicy {
		add("--network-policy")
		if maybe("network-policy-ingress-namespaces") {
			add("--network-policy-ingress-namespaces=" + rapid.SampledFrom([]string{"probe", "a,b"}).Draw(t, "ingress-value"))
		}
		if envMetadata || oidc == "discovery" || oidc == "mixed" {
			add(mh18PeerFlag(t, "network-policy-kube-api")...)
		}
		if oidc == "external" || oidc == "mixed" {
			add(mh18PeerFlag(t, "network-policy-oidc-issuer")...)
		}
	}
	return args, networkPolicy
}

// drawReporterArgs draws flags that "ate-env manifest reporter" accepts and
// that render its Deployment (all but --access-policy, which prints an
// AccessPolicy instead).
func drawReporterArgs(t *rapid.T) []string {
	args := []string{"reporter", "--image=example.com/reporter@sha256:abc"}
	add := func(a ...string) { args = append(args, a...) }
	maybe := func(label string) bool { return rapid.Bool().Draw(t, label) }

	if maybe("namespace") {
		add("--namespace=rep-ns")
	}
	if maybe("out-dir") {
		add("--out-dir=" + rapid.SampledFrom([]string{"/snap", "/data/out", "/tmp/s"}).Draw(t, "out-dir-value"))
	} else {
		add("--bucket=fleet-bucket")
	}
	if maybe("project") {
		add("--project=proj-a")
	}
	if maybe("cluster") {
		add("--cluster=c1")
	}
	if maybe("location") {
		add("--location=us-central1")
	}
	interval := time.Duration(0)
	if maybe("interval") {
		interval = mh18Seconds(t, 1, 600, "interval-value")
		add("--interval=" + interval.String())
	}
	if maybe("snapshot-interval") {
		base := max(interval, reporterDefaultInterval)
		add("--snapshot-interval=" + (base + mh18Seconds(t, 0, 7200, "snapshot-interval-extra")).String())
	}
	if maybe("gcp-service-account") {
		add("--gcp-service-account=ate-env-reporter@central-proj.iam.gserviceaccount.com")
	}
	if maybe("enable-tracing") {
		add("--enable-tracing")
		if maybe("otlp-endpoint") {
			add("--otlp-endpoint=" + rapid.SampledFrom(mh18OTLPEndpoints).Draw(t, "otlp-value"))
		}
		if maybe("otlp-insecure") {
			add("--otlp-insecure")
		}
	}
	if maybe("metrics-port") {
		port := rapid.IntRange(1, 65535).Draw(t, "metrics-port-value")
		if port == reporterHealthPort {
			port++
		}
		add(fmt.Sprintf("--metrics-port=%d", port))
		if maybe("pod-monitoring") {
			add("--pod-monitoring")
		}
	}
	return args
}

// drawCollectorArgs draws flags that "ate-env manifest collector" accepts.
func drawCollectorArgs(t *rapid.T) []string {
	args := []string{"collector",
		"--bucket=" + rapid.SampledFrom([]string{"fleet-bucket", "fleet.spans.example"}).Draw(t, "bucket"),
		"--project=" + rapid.SampledFrom([]string{"cluster-project", "example.com:my-project"}).Draw(t, "project"),
	}
	if rapid.Bool().Draw(t, "namespace") {
		args = append(args, "--namespace=otel")
	}
	if rapid.Bool().Draw(t, "image") {
		args = append(args, "--image="+rapid.SampledFrom([]string{"otel/opentelemetry-collector-contrib:0.170.0", "example.com/otel@sha256:dddd"}).Draw(t, "image-value"))
	}
	if rapid.Bool().Draw(t, "gcp-service-account") {
		args = append(args, "--gcp-service-account="+rapid.SampledFrom([]string{
			"ate-env-collector@central-proj.iam.gserviceaccount.com", "123456-compute@developer.gserviceaccount.com",
		}).Draw(t, "sa-value"))
	}
	return args
}

// renderedPod is a PodSpec found in a manifest and the annotations of the
// object that holds it (the pod template's metadata).
type renderedPod struct {
	spec        corev1.PodSpec
	annotations map[string]string
}

// renderedObjects decodes every PodSpec in out, found as any object with a
// "containers" field in any document whatever its kind, with the
// annotations of its parent's metadata, and every NetworkPolicy.
func renderedObjects(out string) ([]renderedPod, []networkingv1.NetworkPolicy, error) {
	var pods []renderedPod
	var nps []networkingv1.NetworkPolicy
	decode := func(spec, meta any) error {
		raw, err := json.Marshal(spec)
		if err != nil {
			return err
		}
		var pod renderedPod
		if err := yaml.UnmarshalStrict(raw, &pod.spec); err != nil {
			return fmt.Errorf("PodSpec: %w", err)
		}
		if meta != nil {
			raw, err := json.Marshal(meta)
			if err != nil {
				return err
			}
			var m struct {
				Annotations map[string]string `json:"annotations"`
			}
			if err := json.Unmarshal(raw, &m); err != nil {
				return fmt.Errorf("metadata: %w", err)
			}
			pod.annotations = m.Annotations
		}
		pods = append(pods, pod)
		return nil
	}
	var walk func(v any) error
	walk = func(v any) error {
		switch v := v.(type) {
		case map[string]any:
			if spec, ok := v["spec"].(map[string]any); ok {
				if _, ok := spec["containers"]; ok {
					return decode(spec, v["metadata"])
				}
			}
			if _, ok := v["containers"]; ok {
				return decode(v, nil)
			}
			for _, child := range v {
				if err := walk(child); err != nil {
					return err
				}
			}
		case []any:
			for _, child := range v {
				if err := walk(child); err != nil {
					return err
				}
			}
		}
		return nil
	}
	for doc := range strings.SplitSeq(out, "\n---\n") {
		var obj map[string]any
		if err := yaml.Unmarshal([]byte(doc), &obj); err != nil {
			return nil, nil, err
		}
		if obj["kind"] == "NetworkPolicy" {
			var np networkingv1.NetworkPolicy
			if err := yaml.UnmarshalStrict([]byte(doc), &np); err != nil {
				return nil, nil, fmt.Errorf("NetworkPolicy: %w", err)
			}
			nps = append(nps, np)
		}
		if err := walk(obj); err != nil {
			return nil, nil, err
		}
	}
	return pods, nps, nil
}

// restrictedVolumeSources are the volume types MH-18 allows: those of the
// Pod Security Standard restricted profile that need no cluster object of
// their own.
var restrictedVolumeSources = []string{"configMap", "secret", "projected", "emptyDir", "downwardAPI"}

// restrictedSELinuxTypes are the SELinux types that the baseline profile
// allows.
var restrictedSELinuxTypes = []string{"", "container_t", "container_init_t", "container_kvm_t", "container_engine_t"}

// restrictedSysctls are the sysctls that the baseline profile allows.
var restrictedSysctls = []string{
	"kernel.shm_rmid_forced", "net.ipv4.ip_local_port_range", "net.ipv4.ip_unprivileged_port_start",
	"net.ipv4.tcp_syncookies", "net.ipv4.ping_group_range", "net.ipv4.ip_local_reserved_ports",
	"net.ipv4.tcp_keepalive_time", "net.ipv4.tcp_fin_timeout", "net.ipv4.tcp_keepalive_intvl",
	"net.ipv4.tcp_keepalive_probes",
}

// appArmorAnnotationPrefix is the prefix of the annotation that sets the
// AppArmor profile of the container its suffix names.
const appArmorAnnotationPrefix = "container.apparmor.security.beta.kubernetes.io/"

// annotationViolations lists the annotations of a pod that break the
// baseline profile: an AppArmor profile other than runtime/default or
// localhost/<name>.
func annotationViolations(annotations map[string]string) []string {
	var v []string
	for k, val := range annotations {
		if strings.HasPrefix(k, appArmorAnnotationPrefix) && val != "runtime/default" && !strings.HasPrefix(val, "localhost/") {
			v = append(v, fmt.Sprintf("pod annotation %s: %s, want runtime/default or localhost/<profile>", k, val))
		}
	}
	return v
}

// restrictedViolations lists how pod breaks the Pod Security Standard
// restricted profile (and the baseline it includes) as MH-18 states it. It
// follows the list in
// https://kubernetes.io/docs/concepts/security/pod-security-standards/,
// not the manifest code, and is empty when pod meets it.
func restrictedViolations(pod corev1.PodSpec) []string {
	var v []string
	bad := func(format string, a ...any) { v = append(v, fmt.Sprintf(format, a...)) }

	if pod.HostNetwork || pod.HostPID || pod.HostIPC {
		bad("pod uses a host namespace: hostNetwork %v hostPID %v hostIPC %v", pod.HostNetwork, pod.HostPID, pod.HostIPC)
	}
	ps := pod.SecurityContext
	if ps == nil {
		ps = &corev1.PodSecurityContext{}
	}
	if ps.RunAsUser != nil && *ps.RunAsUser == 0 {
		bad("pod runAsUser 0")
	}
	if w := ps.WindowsOptions; w != nil && w.HostProcess != nil && *w.HostProcess {
		bad("pod windowsOptions.hostProcess")
	}
	if se := ps.SELinuxOptions; se != nil && (!slices.Contains(restrictedSELinuxTypes, se.Type) || se.User != "" || se.Role != "") {
		bad("pod seLinuxOptions %+v", *se)
	}
	if a := ps.AppArmorProfile; a != nil && a.Type == corev1.AppArmorProfileTypeUnconfined {
		bad("pod appArmorProfile Unconfined")
	}
	for _, s := range ps.Sysctls {
		if !slices.Contains(restrictedSysctls, s.Name) {
			bad("pod sysctl %s", s.Name)
		}
	}

	for _, vol := range pod.Volumes {
		raw, err := json.Marshal(vol.VolumeSource)
		if err != nil {
			bad("volume %s: %v", vol.Name, err)
			continue
		}
		var sources map[string]json.RawMessage
		if err := json.Unmarshal(raw, &sources); err != nil {
			bad("volume %s: %v", vol.Name, err)
			continue
		}
		if len(sources) != 1 {
			bad("volume %s has %d sources, want one", vol.Name, len(sources))
		}
		for kind := range sources {
			if !slices.Contains(restrictedVolumeSources, kind) {
				bad("volume %s is %s, want one of %v", vol.Name, kind, restrictedVolumeSources)
			}
		}
		if vol.EmptyDir != nil && vol.EmptyDir.SizeLimit == nil {
			bad("emptyDir volume %s has no sizeLimit", vol.Name)
		}
	}

	type container struct {
		kind, name string
		sc         *corev1.SecurityContext
		ports      []corev1.ContainerPort
	}
	var all []container
	for _, c := range pod.InitContainers {
		all = append(all, container{"init container", c.Name, c.SecurityContext, c.Ports})
	}
	for _, c := range pod.Containers {
		all = append(all, container{"container", c.Name, c.SecurityContext, c.Ports})
	}
	for _, c := range pod.EphemeralContainers {
		all = append(all, container{"ephemeral container", c.Name, c.SecurityContext, c.Ports})
	}
	if len(pod.Containers) == 0 {
		bad("pod has no containers")
	}
	for _, c := range all {
		where := c.kind + " " + c.name
		sc := c.sc
		if sc == nil {
			sc = &corev1.SecurityContext{}
		}
		if sc.Privileged != nil && *sc.Privileged {
			bad("%s is privileged", where)
		}
		if sc.AllowPrivilegeEscalation == nil || *sc.AllowPrivilegeEscalation {
			bad("%s: allowPrivilegeEscalation %v, want false", where, sc.AllowPrivilegeEscalation)
		}
		caps := sc.Capabilities
		if caps == nil {
			caps = &corev1.Capabilities{}
		}
		if !slices.Contains(caps.Drop, "ALL") {
			bad("%s: capabilities.drop %v, want ALL", where, caps.Drop)
		}
		for _, add := range caps.Add {
			if add != "NET_BIND_SERVICE" {
				bad("%s adds capability %s", where, add)
			}
		}
		nonRoot := ps.RunAsNonRoot
		if sc.RunAsNonRoot != nil {
			nonRoot = sc.RunAsNonRoot
		}
		if nonRoot == nil || !*nonRoot {
			bad("%s: runAsNonRoot %v (with the pod's), want true", where, nonRoot)
		}
		if sc.RunAsUser != nil && *sc.RunAsUser == 0 {
			bad("%s: runAsUser 0", where)
		}
		seccomp := ps.SeccompProfile
		if sc.SeccompProfile != nil {
			seccomp = sc.SeccompProfile
		}
		if seccomp == nil || seccomp.Type != corev1.SeccompProfileTypeRuntimeDefault {
			bad("%s: seccompProfile %+v (with the pod's), want RuntimeDefault", where, seccomp)
		}
		if sc.ProcMount != nil && *sc.ProcMount != corev1.DefaultProcMount {
			bad("%s: procMount %s", where, *sc.ProcMount)
		}
		if w := sc.WindowsOptions; w != nil && w.HostProcess != nil && *w.HostProcess {
			bad("%s: windowsOptions.hostProcess", where)
		}
		if se := sc.SELinuxOptions; se != nil && (!slices.Contains(restrictedSELinuxTypes, se.Type) || se.User != "" || se.Role != "") {
			bad("%s: seLinuxOptions %+v", where, *se)
		}
		if a := sc.AppArmorProfile; a != nil && a.Type == corev1.AppArmorProfileTypeUnconfined {
			bad("%s: appArmorProfile Unconfined", where)
		}
		for _, p := range c.ports {
			if p.HostPort != 0 {
				bad("%s: port %s has hostPort %d", where, p.Name, p.HostPort)
			}
		}
	}
	return v
}

// egressViolations lists the egress rules of np that name no port.
func egressViolations(np networkingv1.NetworkPolicy) []string {
	var v []string
	for i, rule := range np.Spec.Egress {
		if len(rule.Ports) == 0 {
			v = append(v, fmt.Sprintf("NetworkPolicy %s egress rule %d names no port", np.Name, i))
		}
		for j, p := range rule.Ports {
			if p.Port == nil {
				v = append(v, fmt.Sprintf("NetworkPolicy %s egress rule %d port %d names no port", np.Name, i, j))
			}
		}
	}
	return v
}

// TestMH18RenderedPodsRestricted: MH-18, for any flags that "ate-env
// manifest", "ate-env manifest reporter" and "ate-env manifest collector"
// accept, every rendered PodSpec and its pod template's AppArmor
// annotations meet the restricted profile, and every NetworkPolicy egress
// rule names a port. The generators draw only accepted
// flag sets, so an error fails the test instead of skipping the input.
func TestMH18RenderedPodsRestricted(t *testing.T) {
	fx := writeMH18Fixtures(t)
	for name, draw := range map[string]func(*rapid.T) ([]string, bool){
		"manifest":  func(t *rapid.T) ([]string, bool) { return drawManifestArgs(t, fx) },
		"reporter":  func(t *rapid.T) ([]string, bool) { return drawReporterArgs(t), false },
		"collector": func(t *rapid.T) ([]string, bool) { return drawCollectorArgs(t), false },
	} {
		t.Run(name, func(t *testing.T) {
			rapid.Check(t, func(t *rapid.T) {
				args, networkPolicy := draw(t)
				out, err := mh18Run(args)
				if err != nil {
					t.Fatalf("ate-env manifest %v: %v", args, err)
				}
				pods, nps, err := renderedObjects(out)
				if err != nil {
					t.Fatalf("ate-env manifest %v: %v\n%s", args, err, out)
				}
				if len(pods) == 0 {
					t.Fatalf("ate-env manifest %v renders no PodSpec:\n%s", args, out)
				}
				for _, pod := range pods {
					for _, v := range append(restrictedViolations(pod.spec), annotationViolations(pod.annotations)...) {
						t.Errorf("ate-env manifest %v: %s", args, v)
					}
				}
				wantNPs := 0
				if networkPolicy {
					wantNPs = 1
				}
				if len(nps) != wantNPs {
					t.Fatalf("ate-env manifest %v renders %d NetworkPolicies, want %d", args, len(nps), wantNPs)
				}
				for _, np := range nps {
					for _, v := range egressViolations(np) {
						t.Errorf("ate-env manifest %v: %s", args, v)
					}
				}
			})
		})
	}
}

// TestMH18RestrictedCheckerRejects: the checkers of MH-18 accept a
// restricted pod, annotations and policy written out by hand, and reject
// each single breach of the restricted list; renderedObjects pairs a
// PodSpec with its template's annotations.
func TestMH18RestrictedCheckerRejects(t *testing.T) {
	yes, no := true, false
	root, user := int64(0), int64(1000)
	limit := resource.MustParse("1Gi")
	unmasked := corev1.UnmaskedProcMount
	restricted := func() corev1.PodSpec {
		return corev1.PodSpec{
			SecurityContext: &corev1.PodSecurityContext{
				RunAsNonRoot:   &yes,
				SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
			},
			InitContainers: []corev1.Container{{Name: "init", SecurityContext: &corev1.SecurityContext{
				AllowPrivilegeEscalation: &no,
				Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
			}}},
			Containers: []corev1.Container{{
				Name:  "main",
				Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: 80}},
				SecurityContext: &corev1.SecurityContext{
					AllowPrivilegeEscalation: &no,
					Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}, Add: []corev1.Capability{"NET_BIND_SERVICE"}},
					RunAsUser:                &user,
				},
			}},
			Volumes: []corev1.Volume{
				{Name: "cm", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{}}},
				{Name: "secret", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{}}},
				{Name: "projected", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{}}},
				{Name: "downward", VolumeSource: corev1.VolumeSource{DownwardAPI: &corev1.DownwardAPIVolumeSource{}}},
				{Name: "scratch", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: &limit}}},
			},
		}
	}
	if v := restrictedViolations(restricted()); len(v) != 0 {
		t.Fatalf("restricted pod: %v, want none", v)
	}
	for name, breach := range map[string]func(*corev1.PodSpec){
		"no pod securityContext":       func(p *corev1.PodSpec) { p.SecurityContext = nil },
		"no runAsNonRoot":              func(p *corev1.PodSpec) { p.SecurityContext.RunAsNonRoot = nil },
		"container runAsNonRoot false": func(p *corev1.PodSpec) { p.Containers[0].SecurityContext.RunAsNonRoot = &no },
		"pod runAsUser 0":              func(p *corev1.PodSpec) { p.SecurityContext.RunAsUser = &root },
		"container runAsUser 0":        func(p *corev1.PodSpec) { p.Containers[0].SecurityContext.RunAsUser = &root },
		"no seccomp":                   func(p *corev1.PodSpec) { p.SecurityContext.SeccompProfile = nil },
		"seccomp Unconfined": func(p *corev1.PodSpec) {
			p.SecurityContext.SeccompProfile.Type = corev1.SeccompProfileTypeUnconfined
		},
		"container seccomp Unconfined": func(p *corev1.PodSpec) {
			p.Containers[0].SecurityContext.SeccompProfile = &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeUnconfined}
		},
		"no container securityContext": func(p *corev1.PodSpec) { p.Containers[0].SecurityContext = nil },
		"escalation unset":             func(p *corev1.PodSpec) { p.Containers[0].SecurityContext.AllowPrivilegeEscalation = nil },
		"init container escalation":    func(p *corev1.PodSpec) { p.InitContainers[0].SecurityContext.AllowPrivilegeEscalation = &yes },
		"no drop ALL":                  func(p *corev1.PodSpec) { p.Containers[0].SecurityContext.Capabilities.Drop = nil },
		"init container no drop ALL":   func(p *corev1.PodSpec) { p.InitContainers[0].SecurityContext.Capabilities = nil },
		"adds SYS_ADMIN": func(p *corev1.PodSpec) {
			p.Containers[0].SecurityContext.Capabilities.Add = []corev1.Capability{"SYS_ADMIN"}
		},
		"privileged":         func(p *corev1.PodSpec) { p.Containers[0].SecurityContext.Privileged = &yes },
		"procMount Unmasked": func(p *corev1.PodSpec) { p.Containers[0].SecurityContext.ProcMount = &unmasked },
		"hostNetwork":        func(p *corev1.PodSpec) { p.HostNetwork = true },
		"hostPID":            func(p *corev1.PodSpec) { p.HostPID = true },
		"hostIPC":            func(p *corev1.PodSpec) { p.HostIPC = true },
		"hostPort":           func(p *corev1.PodSpec) { p.Containers[0].Ports[0].HostPort = 80 },
		"unsafe sysctl": func(p *corev1.PodSpec) {
			p.SecurityContext.Sysctls = []corev1.Sysctl{{Name: "kernel.msgmax", Value: "1"}}
		},
		"seLinux type": func(p *corev1.PodSpec) { p.SecurityContext.SELinuxOptions = &corev1.SELinuxOptions{Type: "spc_t"} },
		"appArmor Unconfined": func(p *corev1.PodSpec) {
			p.Containers[0].SecurityContext.AppArmorProfile = &corev1.AppArmorProfile{Type: corev1.AppArmorProfileTypeUnconfined}
		},
		"hostProcess": func(p *corev1.PodSpec) {
			p.SecurityContext.WindowsOptions = &corev1.WindowsSecurityContextOptions{HostProcess: &yes}
		},
		"emptyDir without sizeLimit":   func(p *corev1.PodSpec) { p.Volumes[4].EmptyDir.SizeLimit = nil },
		"no containers":                func(p *corev1.PodSpec) { p.Containers = nil },
		"ephemeral container defaults": func(p *corev1.PodSpec) { p.EphemeralContainers = []corev1.EphemeralContainer{{}} },
		"hostPath volume": func(p *corev1.PodSpec) {
			p.Volumes = append(p.Volumes, corev1.Volume{Name: "host", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/"}}})
		},
		"persistentVolumeClaim volume": func(p *corev1.PodSpec) {
			p.Volumes = append(p.Volumes, corev1.Volume{Name: "pvc", VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "c"},
			}})
		},
	} {
		t.Run(name, func(t *testing.T) {
			pod := restricted()
			breach(&pod)
			if v := restrictedViolations(pod); len(v) == 0 {
				t.Errorf("restrictedViolations = none, want a violation")
			}
		})
	}

	if v := annotationViolations(map[string]string{
		appArmorAnnotationPrefix + "main": "runtime/default",
		appArmorAnnotationPrefix + "init": "localhost/profile",
		"prometheus.io/scrape":            "true",
	}); len(v) != 0 {
		t.Errorf("allowed annotations: %v, want none", v)
	}
	for _, val := range []string{"unconfined", ""} {
		if v := annotationViolations(map[string]string{appArmorAnnotationPrefix + "main": val}); len(v) == 0 {
			t.Errorf("AppArmor annotation %q: annotationViolations = none, want a violation", val)
		}
	}
	pods, _, err := renderedObjects(`kind: Deployment
spec:
  template:
    metadata:
      annotations:
        ` + appArmorAnnotationPrefix + `main: unconfined
    spec:
      containers:
      - name: main`)
	if err != nil || len(pods) != 1 || pods[0].annotations[appArmorAnnotationPrefix+"main"] != "unconfined" {
		t.Errorf("renderedObjects = %+v, %v, want one pod with the template's annotation", pods, err)
	}

	tcp := corev1.ProtocolTCP
	port := intstr.FromInt32(443)
	withPort := networkingv1.NetworkPolicyEgressRule{Ports: []networkingv1.NetworkPolicyPort{{Protocol: &tcp, Port: &port}}}
	np := func(rules ...networkingv1.NetworkPolicyEgressRule) networkingv1.NetworkPolicy {
		return networkingv1.NetworkPolicy{Spec: networkingv1.NetworkPolicySpec{Egress: rules}}
	}
	if v := egressViolations(np(withPort)); len(v) != 0 {
		t.Fatalf("egress with a port: %v, want none", v)
	}
	for name, rule := range map[string]networkingv1.NetworkPolicyEgressRule{
		"no ports":       {},
		"protocol alone": {Ports: []networkingv1.NetworkPolicyPort{{Protocol: &tcp}}},
	} {
		if v := egressViolations(np(withPort, rule)); len(v) == 0 {
			t.Errorf("%s: egressViolations = none, want a violation", name)
		}
	}
}
