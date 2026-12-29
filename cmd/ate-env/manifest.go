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
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/hostcheck"
	"github.com/agent-substrate/env/internal/portproxy"
	"github.com/agent-substrate/env/internal/routertls"
	"github.com/agent-substrate/env/internal/sidecarenv"
	"github.com/spf13/cobra"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	atev1 "go.ate.dev/substrate/api/infra/k8s/ate/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	k8svalidation "k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/yaml"
)

// apiName is the name of the API service Deployment and Service.
const apiName = "ate-env-api"

// defaultAuthTokenSecret is the Secret, key token, that holds the bearer
// token ate-env-api requires from its callers unless --insecure-no-auth is
// given. "ate-env manifest auth-secret" prints one.
const (
	defaultAuthTokenSecret = "ate-env-api-token"
	authTokenSecretKey     = "token"
	authTokenMountPath     = "/var/run/secrets/ate-env-auth"
)

// The Secret of --auth-tokens-secret holds ate-env-api's named tokens in key
// tokens. The Deployment mounts it as a directory without subPath, so an
// update reaches the pod (CA-50).
const (
	authTokensSecretKey = "tokens"
	authTokensMountPath = "/var/run/secrets/ate-env-auth-tokens"
)

// authTokenBytes is the size of a generated caller token before hex encoding.
const authTokenBytes = 32

// The Secret of --api-port-capability-secret holds ate-env-api's port
// capability keys in key keys.yaml. The Deployment mounts it as a directory
// without subPath, so a rotation reaches the pod (CA-75). "ate-env manifest
// port-capability-secret" prints one with a key of portCapabilityKeyBytes.
const (
	defaultPortCapabilitySecret = "ate-env-api-port-capability"
	portCapabilitySecretKey     = "keys.yaml"
	portCapabilityMountPath     = "/var/run/secrets/ate-env-port-capability"
	portCapabilityKeyBytes      = 32
)

// Where the API deployment mounts the credentials for the router's TLS
// listeners: the pod identity credential bundle and the servicedns trust
// bundle, the same paths the router itself uses.
const (
	routerCredentialBundlePath = "/run/podidentity.podcert.ate.dev/credential-bundle.pem"
	routerTrustBundlePath      = "/run/servicedns-ca/trust-bundle.pem"
)

// Values of --api-tls: where ate-env-api's serving certificate comes from.
const (
	apiTLSOff     = "off"
	apiTLSPodcert = "podcert"
	apiTLSSecret  = "secret"
)

// Where the API deployment mounts its serving certificate: the servicedns
// credential bundle with --api-tls=podcert, the kubernetes.io/tls Secret with
// --api-tls=secret.
const (
	apiTLSCredentialBundlePath = "/run/servicedns.podcert.ate.dev/credential-bundle.pem"
	apiTLSSecretMountPath      = "/var/run/secrets/ate-env-tls"
)

// servicednsTrustBundle returns the mount and the volume that project the
// servicedns trust bundle at routerTrustBundlePath. The bundle signs the
// router's and ate-api-server's serving certificates.
func servicednsTrustBundle() (corev1.VolumeMount, corev1.Volume) {
	return clusterTrustBundle("servicedns.podcert.ate.dev/identity", routerTrustBundlePath)
}

// clusterTrustBundle returns the mount and the volume that project the live
// ClusterTrustBundle of signer at bundlePath. The volume is named after the
// directory of bundlePath, and the kubelet rewrites the file on rotation.
func clusterTrustBundle(signer, bundlePath string) (corev1.VolumeMount, corev1.Volume) {
	name := path.Base(path.Dir(bundlePath))
	return corev1.VolumeMount{Name: name, MountPath: path.Dir(bundlePath), ReadOnly: true},
		corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
			Sources: []corev1.VolumeProjection{{ClusterTrustBundle: &corev1.ClusterTrustBundleProjection{
				SignerName:    &signer,
				LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"podcert.ate.dev/canarying": "live"}},
				Path:          path.Base(bundlePath),
			}}},
		}}}
}

// podidentitySigner signs the pod identity certificates of Substrate: one
// SPIFFE ID of the pod's ServiceAccount in each.
const podidentitySigner = "podidentity.podcert.ate.dev/identity"

// Values of --api-client-ca, and where the API deployment mounts the client
// CA bundle that it passes to -tls-client-ca-file (CA-17).
const (
	apiClientCAPodidentity     = "podidentity"
	apiClientCATrustBundlePath = "/run/podidentity-ca/trust-bundle.pem"
)

// workerPoolLabel labels the WorkerPool with its own name, and templates
// select their pool by it. Substrate copies a pool's labels to its workers and
// matches a template's workerSelector against them. Since substrate#2780 the
// template names no sandbox class, thus without a selector an actor that
// boots without a snapshot can land on any pool of any class in the cluster.
const workerPoolLabel = "ate-env/workerpool"

// domainLabel labels a domain WorkerPool and its target nodes with a placement
// domain name (d0, d1, ...). Substrate's WorkerPoolSyncer copies only
// WorkerPool metadata.labels onto Worker.labels and ignores node identity, so
// addressing individual nodes or node groups through Actor.worker_selector
// takes one WorkerPool per domain. Each domain pool keeps workerPoolLabel so
// one base ActorTemplate selects all domains and bakes one shared golden
// snapshot per image.
const domainLabel = "ate-env/domain"

// maxDomains bounds --domains and offset + domains so domain indices stay in
// d0..d9999.
const maxDomains = 10000

// defaultWorkerPool is the pool name `ate-env manifest` gives its WorkerPool,
// <template>-workerpool, unless --workerpool says otherwise.
func defaultWorkerPool(template string) string { return template + "-workerpool" }

// domainPoolName names one placement-domain WorkerPool under pool.
func domainPoolName(pool string, index int) string {
	return fmt.Sprintf("%s-d%d", pool, index)
}

// defaultTemplatePool is the pool a template selects unless --workerpool says
// otherwise: the one `ate-env manifest` creates with its defaults. A cluster
// usually runs one pool and registers many templates on it, thus the default
// does not follow the template's own name.
var defaultTemplatePool = defaultWorkerPool(apiservice.DefaultTemplate)

// maxLabelValueLen is the Kubernetes limit on a label value. The pool name is
// the value of workerPoolLabel, thus it must fit, while a WorkerPool name
// itself can be longer.
const maxLabelValueLen = 63

func checkWorkerPoolName(pool string) error {
	if len(pool) > maxLabelValueLen {
		return fmt.Errorf("worker pool name %q has %d characters; it is the value of the %s label, "+
			"which allows %d: pass a shorter --workerpool", pool, len(pool), workerPoolLabel, maxLabelValueLen)
	}
	if errs := k8svalidation.IsDNS1123Subdomain(pool); len(errs) > 0 {
		return fmt.Errorf("worker pool name %q: %s", pool, strings.Join(errs, ", "))
	}
	if errs := k8svalidation.IsValidLabelValue(pool); len(errs) > 0 {
		return fmt.Errorf("worker pool name %q (label %s): %s", pool, workerPoolLabel, strings.Join(errs, ", "))
	}
	return nil
}

// sandboxConfigName is the Substrate SandboxConfig the WorkerPool's gvisor
// sandbox class refers to. `ate-setup deploy ate-system` installs exactly this
// one, so a pool declared with it is schedulable on a stock install. Since
// substrate#2780 the ActorTemplate names no sandbox: the worker pool decides.
const sandboxConfigName = "gvisor-default"

// Default compute limits for each actor. Substrate requires both on every
// ActorTemplate since substrate#2285 and books them against worker capacity.
// One CPU and 2 GiB double worker scheduling density over 2 CPUs / 4 GiB and
// bound noisy-neighbor CPU bursts under gVisor. Pass --cpu and --memory to
// tune for the workload (for example 500m / 1Gi or 250m / 512Mi for tool-wait
// RL, or 2 / 4Gi for heavier sidecars).
const (
	defaultActorCPU    = "1"
	defaultActorMemory = "2Gi"
)

// Wakeup-probe timeouts. Substrate fails an actor start or resume whose
// probe has not answered 200 within the template's timeout_seconds (1 to
// 3600; 30 when unset). The guest's /readyz waits for each --sidecar-readyz
// URL, so a template with one inherits its sidecar's boot time: an OpenHands
// agent-server takes 20 to 26 s on a quiet node and 22 to 29 s with 3 to 4
// boots per node (p50 27.9 s), and 7 boots per node exceed 30 s. RL groups
// start this way, many rollouts of one new task image at once, thus such a
// template gets four times Substrate's 30 s default: about twice the 60 to
// 65 s that 8 boots on a 16-CPU node extrapolate to.
const (
	substrateWakeupTimeout = 30 * time.Second
	sidecarWakeupTimeout   = 120 * time.Second
	maxWakeupTimeout       = 3600 * time.Second
)

// manifestConfig holds configuration for generating Kubernetes deployment manifests.
type manifestConfig struct {
	namespace          string
	template           string
	workerPool         string
	workerImage        string
	replicas           int32
	domains            int
	domainOffset       int
	nodeSelector       map[string]string
	apiImage           string
	apiReplicas        int32
	apiPort            int32
	authTokenSecret    string
	insecureNoAuth     bool
	portProxyAtespaces string
	// listAtespaces are the atespaces ListEnvironments reads
	// (ate-env-api's -list-environments-atespaces); empty leaves the
	// server default.
	listAtespaces string
	// defaultEgressPolicy is the content of --default-egress-policy-file,
	// checked: the default egress policy of ate-env-api, rendered as a
	// ConfigMap that the Deployment mounts (EG-28). Nil renders none.
	defaultEgressPolicy []byte
	// authzPolicy is the content of --api-authz-policy-file, checked: the
	// per-caller authorization policy of ate-env-api, rendered as a ConfigMap
	// that the Deployment mounts read-only as a directory without subPath
	// (CA-18). Empty renders none.
	authzPolicy []byte
	// apiClientCA is --api-client-ca: empty, or podidentity to pass the
	// podidentity trust bundle to -tls-client-ca-file (CA-17).
	apiClientCA string
	// oidcConfig is the content of --api-oidc-config-file, checked with the
	// start checks of CA-27, rendered as a ConfigMap that the Deployment
	// mounts (CA-17). Empty renders none. oidcDiscovery is set when a
	// provider reads its discovery token from oidcDiscoveryTokenFile: the
	// manifest then mounts that token and the cluster's CA, and binds the
	// issuer discovery ClusterRole. oidcExternal is set when a provider does
	// not use oidcDiscoveryTokenFile.
	oidcConfig    []byte
	oidcDiscovery bool
	oidcExternal  bool
	// portProxyHostSuffix is the domain of the port proxy's hostname form
	// (ate-env-api's -port-proxy-host-suffix); empty leaves the form off.
	portProxyHostSuffix string
	// egressPolicyCacheTTL is ate-env-api's -egress-policy-cache-ttl,
	// rendered only when egressPolicyCacheTTLSet: 0 is a valid TTL.
	egressPolicyCacheTTL    time.Duration
	egressPolicyCacheTTLSet bool
	// routerPoolSize and reactiveWake are ate-env-api's -router-pool-size
	// and -reactive-wake. Each is rendered only when its flag is set: 0 and
	// false are valid values, and a server flag overrides the server's
	// ATE_ENV_ROUTER_POOL_SIZE and ATE_ENV_REACTIVE_WAKE.
	routerPoolSize    int
	routerPoolSizeSet bool
	reactiveWake      bool
	reactiveWakeSet   bool
	// wakeNoCapacityGrace is ate-env-api's -wake-no-capacity-grace, rendered
	// only when positive. The server has no environment variable for it, and
	// 0 is its default (wait the whole wake budget), so 0 needs no flag.
	wakeNoCapacityGrace time.Duration
	// derivedTemplatesPerAtespace is ate-env-api's
	// --derived-templates-per-atespace, rendered only when positive (TG-7).
	// The server has no environment variable for it, and 0 is its default (no
	// limit), so 0 needs no flag.
	derivedTemplatesPerAtespace int
	// maxSnapshotsPerAtespace is ate-env-api's -max-snapshots-per-atespace,
	// rendered only when positive (SN-11). Works with or without
	// environmentMetadata; 0 is the server default (no limit).
	maxSnapshotsPerAtespace int
	// templateGCIdle, templateGCFailedIdle, and templateGCDryRun are
	// ate-env-api's --template-gc-idle, --template-gc-failed-idle, and
	// --template-gc-dry-run flags, rendered only when templateGCIdle is
	// positive (TG-38).
	templateGCIdle          time.Duration
	templateGCFailedIdle    time.Duration
	templateGCFailedIdleSet bool
	templateGCDryRun        bool
	// environmentMetadata turns on ate-env-api's store for the labels and
	// the deadline of an environment: the server flag, a Role and a
	// RoleBinding on ConfigMaps in the namespace, and the Kubernetes API
	// token in the pod.
	environmentMetadata bool
	// allowedHosts are host names, next to the Service's in-cluster names,
	// that HTTP callers may send to ate-env-api (its -allowed-hosts).
	allowedHosts []string
	// routerTLS mounts the pod identity certificate and the servicedns trust
	// bundle into ate-env-api and points it at the router's TLS listeners,
	// the only ones Substrate serves since v0.6.0. Off only for the test
	// fakes, which serve the plaintext listeners.
	routerTLS bool
	// apiTLS is --api-tls: off, podcert or secret. apiTLSSecret names the
	// kubernetes.io/tls Secret of --api-tls=secret.
	apiTLS       string
	apiTLSSecret string

	// authTokensSecret is --auth-tokens-secret: the Secret whose key tokens
	// ate-env-api reads with -auth-tokens-file (CA-50). Empty renders none.
	authTokensSecret string
	// portCapabilitySecret is --api-port-capability-secret: the Secret whose
	// key keys.yaml ate-env-api reads with -port-capability-key-file
	// (CA-75). Empty renders none.
	portCapabilitySecret string

	// Telemetry of ate-env-api. enableTracing renders --enable-tracing;
	// otlpEndpoint and otlpInsecure set OTEL_EXPORTER_OTLP_ENDPOINT and
	// OTEL_EXPORTER_OTLP_INSECURE for its exporter. metricsPort, when not
	// zero, renders --metrics-listen-addr=:<port> and exposes the port as
	// "metrics" on the container and the Service, with prometheus.io scrape
	// annotations on the pod; zero leaves metrics off (the server's
	// listener is off unless --metrics-listen-addr is set).
	enableTracing bool
	otlpEndpoint  string
	otlpInsecure  bool
	metricsPort   int32
	// podMonitoring adds a Managed Service for Prometheus PodMonitoring
	// that scrapes the metrics port every podMonitoringInterval; it needs
	// metricsPort.
	podMonitoring bool

	// networkPolicy adds the NetworkPolicy of ate-env-api
	// (docs/plans/manifest-hardening). networkPolicyIngressNamespaces
	// narrows its API port to those namespaces. networkPolicyKubeAPIValues
	// and networkPolicyOIDCIssuerValues are the --network-policy-kube-api
	// and --network-policy-oidc-issuer values, parsed into
	// networkPolicyKubeAPI and networkPolicyOIDCIssuer by
	// validateNetworkPolicyPeers, and otlpPort is the port of otlpEndpoint,
	// set by validateNetworkPolicy.
	networkPolicy                  bool
	networkPolicyIngressNamespaces []string
	networkPolicyKubeAPIValues     []string
	networkPolicyKubeAPI           []ipBlockPeer
	networkPolicyOIDCIssuerValues  []string
	networkPolicyOIDCIssuer        []ipBlockPeer
	otlpPort                       int32
}

// podMonitoringInterval is the scrape interval of the PodMonitoring, the
// resolution the fleet site's metrics need (FS-6).
const podMonitoringInterval = "5s"

// commaStringsFlag collects repeatable or comma-separated strings while
// keeping empty segments and newlines intact so a trailing --flag="",
// trailing comma, or newline-separated value fails validation instead of
// disappearing into pflag's CSV parser.
type commaStringsFlag []string

func (f *commaStringsFlag) String() string {
	if len(*f) == 0 {
		return ""
	}
	return "[" + strings.Join(*f, ",") + "]"
}

func (f *commaStringsFlag) Set(val string) error {
	*f = append(*f, strings.Split(val, ",")...)
	return nil
}

func (f *commaStringsFlag) Type() string { return "strings" }

// resolveWorkerPools fills default names and validates the WorkerPool fields
// shared by `ate-env manifest` and `ate-env manifest workerpool`.
func (c *manifestConfig) resolveWorkerPools(cmd *cobra.Command, nodeSelectorItems []string) error {
	for _, f := range []string{"template", "workerpool"} {
		if cmd.Flags().Changed(f) && strings.TrimSpace(cmd.Flags().Lookup(f).Value.String()) == "" {
			return fmt.Errorf("--%s must not be empty; omit it for the default", f)
		}
	}
	c.namespace = strings.TrimSpace(c.namespace)
	if c.namespace == "" {
		return errors.New("--namespace is empty")
	}
	if errs := k8svalidation.IsDNS1123Label(c.namespace); len(errs) > 0 {
		return fmt.Errorf("--namespace %q: %s", c.namespace, strings.Join(errs, ", "))
	}
	c.template = strings.TrimSpace(c.template)
	if c.template == "" {
		c.template = apiservice.DefaultTemplate
	}
	c.workerPool = strings.TrimSpace(c.workerPool)
	if c.workerPool == "" {
		c.workerPool = defaultWorkerPool(c.template)
	}
	if err := checkWorkerPoolName(c.workerPool); err != nil {
		return err
	}
	if c.replicas < 0 {
		return fmt.Errorf("--replicas %d: want 0 or more", c.replicas)
	}
	domainsChanged := cmd.Flags().Changed("domains")
	offsetChanged := cmd.Flags().Lookup("domain-offset") != nil && cmd.Flags().Changed("domain-offset")
	if (domainsChanged && c.domains < 1) || c.domains < 0 {
		return fmt.Errorf("--domains %d: want at least 1, or omit --domains for one shared pool", c.domains)
	}
	if c.domains > maxDomains {
		return fmt.Errorf("--domains %d exceeds the maximum of %d", c.domains, maxDomains)
	}
	if offsetChanged && c.domains == 0 {
		return errors.New("--domain-offset requires --domains")
	}
	if c.domainOffset < 0 {
		return fmt.Errorf("--domain-offset %d: want 0 or more", c.domainOffset)
	}
	if c.domains > 0 {
		if c.domainOffset > maxDomains-c.domains {
			return fmt.Errorf("--domain-offset %d with --domains %d exceeds the maximum domain index (%d)",
				c.domainOffset, c.domains, maxDomains-1)
		}
		// atecontroller sets ate.dev/worker-pool=<wp.Name> on each worker pod,
		// so the longest generated WorkerPool name must also fit a label value.
		lastName := domainPoolName(c.workerPool, c.domainOffset+c.domains-1)
		if len(lastName) > maxLabelValueLen {
			return fmt.Errorf("worker pool name %q has %d characters; Substrate's ate.dev/worker-pool label allows %d: pass a shorter --workerpool",
				lastName, len(lastName), maxLabelValueLen)
		}
	}
	sel, err := parseNodeSelector(nodeSelectorItems)
	if err != nil {
		return err
	}
	c.nodeSelector = sel
	return nil
}

// parseNodeSelector parses and validates --node-selector key=value pairs as
// Kubernetes label keys and values.
func parseNodeSelector(items []string) (map[string]string, error) {
	sel, err := parseLabelSelector("--node-selector", items)
	if err != nil {
		return nil, err
	}
	for _, key := range slices.Sorted(maps.Keys(sel)) {
		if errs := k8svalidation.IsQualifiedName(key); len(errs) > 0 {
			return nil, fmt.Errorf("--node-selector key %q: %s", key, strings.Join(errs, ", "))
		}
		if errs := k8svalidation.IsValidLabelValue(sel[key]); len(errs) > 0 {
			return nil, fmt.Errorf("--node-selector %s=%q: %s", key, sel[key], strings.Join(errs, ", "))
		}
	}
	if _, exists := sel[domainLabel]; exists {
		return nil, fmt.Errorf("--node-selector cannot set %s; pass --domains to render domain pools", domainLabel)
	}
	return sel, nil
}

// checkWorkerImage ensures --worker-image is set.
func checkWorkerImage(workerImage string) error {
	if workerImage == "" {
		return errors.New(`--worker-image is required: the worker image is
ateworker-gvisor from the Substrate repo and must match the Substrate version
deployed on your cluster. From a Substrate checkout at that version run
"go run ./cmd/ate-setup publish worker-images": it pushes the images and
prints the digest-pinned refs to use. Pin by digest: a registry's :latest
is whatever was built last, and a stale worker image registers workers
with no capacity`)
	}
	return nil
}

// resolveAuth applies --insecure-no-auth and rejects an empty --auth-token-secret.
func (c *manifestConfig) resolveAuth(secretChanged bool) error {
	if c.insecureNoAuth {
		if secretChanged {
			return errors.New("--auth-token-secret and --insecure-no-auth cannot be used together")
		}
		c.authTokenSecret = ""
		return nil
	}
	c.authTokenSecret = strings.TrimSpace(c.authTokenSecret)
	if c.authTokenSecret == "" {
		return errors.New("--auth-token-secret is empty; pass --insecure-no-auth to deploy ate-env-api without a caller token")
	}
	return nil
}

// checkAuthTokensSecret checks --auth-tokens-secret when it is set.
func (c *manifestConfig) checkAuthTokensSecret(changed bool) error {
	if !changed {
		return nil
	}
	if c.insecureNoAuth {
		return errors.New("--auth-tokens-secret cannot be set with --insecure-no-auth: ate-env-api refuses -insecure-no-auth with -auth-tokens-file at start")
	}
	c.authTokensSecret = strings.TrimSpace(c.authTokensSecret)
	if c.authTokensSecret == "" {
		return errors.New("--auth-tokens-secret is empty; omit it to deploy without named tokens")
	}
	return nil
}

// checkPortCapabilitySecret checks --api-port-capability-secret when it is
// set.
func (c *manifestConfig) checkPortCapabilitySecret(changed bool) error {
	if !changed {
		return nil
	}
	if c.insecureNoAuth {
		return errors.New("--api-port-capability-secret cannot be set with --insecure-no-auth: ate-env-api refuses -port-capability-key-file without an authenticator")
	}
	c.portCapabilitySecret = strings.TrimSpace(c.portCapabilitySecret)
	if c.portCapabilitySecret == "" {
		return errors.New("--api-port-capability-secret is empty; omit it to deploy without v2 port capabilities")
	}
	return nil
}

// validateAPITLS checks --api-tls and --api-tls-secret.
func (c *manifestConfig) validateAPITLS() error {
	c.apiTLSSecret = strings.TrimSpace(c.apiTLSSecret)
	switch c.apiTLS {
	case apiTLSOff:
	case apiTLSPodcert:
		if !c.routerTLS {
			return errors.New("--api-tls=podcert, the default, needs --api-router-tls: both use the podcert signers of Substrate. With --api-router-tls=false, pass --api-tls=off or --api-tls=secret")
		}
	case apiTLSSecret:
		if c.apiTLSSecret == "" {
			return errors.New("--api-tls=secret needs --api-tls-secret, the kubernetes.io/tls Secret to serve")
		}
		return nil
	default:
		return fmt.Errorf("--api-tls %q: want off, podcert or secret", c.apiTLS)
	}
	if c.apiTLSSecret != "" {
		return fmt.Errorf("--api-tls-secret needs --api-tls=secret, got --api-tls=%s", c.apiTLS)
	}
	return nil
}

// metricsPortName names the metrics port on the ate-env-api container and
// Service, and on the ate-env-reporter container.
const metricsPortName = "metrics"

func (c *manifestConfig) resolveImages() error {
	if err := checkWorkerImage(c.workerImage); err != nil {
		return err
	}
	if c.apiImage == "" {
		return errors.New(`--api-image is required when ate-env is built from source; release
binaries default it to the ate-env-api image published with the release
(see docs/release.md), or build and push your own with make images`)
	}
	return nil
}

// validateTelemetry checks the telemetry flags of the API deployment.
func (c *manifestConfig) validateTelemetry() error {
	if c.metricsPort < 0 || c.metricsPort > 65535 {
		return fmt.Errorf("--metrics-port %d is not a port number", c.metricsPort)
	}
	if c.metricsPort != 0 && c.metricsPort == c.apiPort {
		return fmt.Errorf("--metrics-port %d is the API port; metrics are served on a listener of their own", c.metricsPort)
	}
	if c.podMonitoring && c.metricsPort == 0 {
		return errors.New("--pod-monitoring needs --metrics-port: there is no metrics port to scrape")
	}
	return nil
}

// validateTemplateGC checks the template GC flags of the API deployment
// (TG-38).
func (c *manifestConfig) validateTemplateGC(changed func(string) bool) error {
	c.templateGCFailedIdleSet = changed("api-template-gc-failed-idle")
	if c.templateGCIdle == 0 {
		if c.templateGCFailedIdleSet {
			return errors.New("--api-template-gc-failed-idle needs --api-template-gc-idle")
		}
		if c.templateGCDryRun {
			return errors.New("--api-template-gc-dry-run needs --api-template-gc-idle")
		}
		return nil
	}
	if c.templateGCIdle < apiservice.MinTemplateGCIdle {
		return fmt.Errorf("--api-template-gc-idle %s: want 0 or at least %s", c.templateGCIdle, apiservice.MinTemplateGCIdle)
	}
	if !c.environmentMetadata {
		return errors.New("--api-template-gc-idle needs --environment-metadata")
	}
	if c.templateGCFailedIdle < apiservice.MinTemplateGCFailedIdle {
		return fmt.Errorf("--api-template-gc-failed-idle %s: want at least %s when --api-template-gc-idle is set", c.templateGCFailedIdle, apiservice.MinTemplateGCFailedIdle)
	}
	return nil
}

// templateConfig holds configuration for generating a Substrate ActorTemplate manifest.
type templateConfig struct {
	template string
	// workerPool is the WorkerPool the template's actors run on; the template
	// selects it by workerPoolLabel.
	workerPool      string
	atespace        string
	guestImage      string
	guestCommand    []string
	snapshotsBucket string
	// rootfsImage, when set, is the digest-pinned image the actor runs; the
	// guest is then mounted into it as an image volume instead of being the
	// container image itself.
	rootfsImage string
	// workspace, when set, is passed to the guest as -workspace.
	workspace string
	// layers are extra runtimes mounted as read-only image volumes, each
	// "name=image@sha256:...=/mount/path".
	layers []string
	// sidecars are command lines the guest starts and supervises next to
	// itself (absolute binary path first), one per -sidecar flag.
	sidecars []string
	// sidecarReadyz are URLs the guest's /readyz waits for.
	sidecarReadyz []string
	// cpu and memory are the actor's compute limits as Kubernetes quantities.
	// Empty means defaultActorCPU and defaultActorMemory.
	cpu    string
	memory string
	// wakeupTimeout is the wakeup probe's timeout_seconds as a duration.
	// Zero means sidecarWakeupTimeout with --sidecar-readyz and
	// substrateWakeupTimeout without.
	wakeupTimeout time.Duration
	// env are extra container environment variables, each NAME=VALUE. The
	// guest passes its environment to sidecars, so this is how a runtime
	// layer's daemon is configured. Commands that the guest starts inherit
	// them too.
	env []string
	// sidecarEnv are environment variables, each NAME=VALUE, that only the
	// sidecars get: the container carries them as sidecarenv.Prefix+NAME,
	// and the guest removes them from its own environment at start.
	sidecarEnv []string
	// addCapabilities are Linux capabilities the actor's container gets on
	// top of Substrate's default set, named as Substrate names them: upper
	// case, without the CAP_ prefix.
	addCapabilities []string
	// snapshotFidelity is what a suspend keeps, one of the snapshotFidelities
	// keys. Empty means memory, the fidelity every template had before the
	// flag.
	snapshotFidelity string
	// goldenSnapshot is "enabled" or "disabled", rendered as the template's
	// golden snapshot mode. Empty renders no mode, which Substrate reads as
	// enabled.
	goldenSnapshot string
}

// snapshotFidelities maps --snapshot-fidelity to the template's
// snapshotConfig.preferredFidelity.
//
// Substrate has a third fidelity, VOLUMES, which keeps durable volumes only.
// The template this command renders has no durable volume, and a suspend of
// its actors then fails in the worker ("no durable-dir volumes found") and
// leaves the actor CRASHED, so validateSnapshot refuses it.
var snapshotFidelities = map[string]ateapipb.SnapshotFidelity{
	"memory": ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
	"rootfs": ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
}

// goldenSnapshotModes maps --golden-snapshot to the template's
// snapshotConfig.goldenSnapshotConfig.mode.
var goldenSnapshotModes = map[string]ateapipb.GoldenSnapshotMode{
	"enabled":  ateapipb.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_ENABLED,
	"disabled": ateapipb.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED,
}

// validateSnapshot checks --snapshot-fidelity and --golden-snapshot. Both
// are exact, lower-case words: a typo must not fall back to memory, which
// is the fidelity a process that cannot be checkpointed has to avoid.
func (c *templateConfig) validateSnapshot() error {
	if c.snapshotFidelity == "volumes" {
		return errors.New("--snapshot-fidelity volumes: this template has no durable volume, so a suspend would fail and leave the environment crashed; want memory or rootfs")
	}
	if c.snapshotFidelity != "" {
		if _, ok := snapshotFidelities[c.snapshotFidelity]; !ok {
			return fmt.Errorf("--snapshot-fidelity %q: want memory or rootfs", c.snapshotFidelity)
		}
	}
	if c.goldenSnapshot != "" {
		if _, ok := goldenSnapshotModes[c.goldenSnapshot]; !ok {
			return fmt.Errorf("--golden-snapshot %q: want enabled or disabled", c.goldenSnapshot)
		}
	}
	return nil
}

// snapshotConfig returns the template's snapshotConfig for the two flags.
// validateSnapshot checked them.
func (c *templateConfig) snapshotConfig() *ateapipb.SnapshotConfig {
	sc := &ateapipb.SnapshotConfig{
		// Empty means the cluster's --snapshot-location. Substrate rejects a
		// value unless its PerTemplateSnapshotLocation preview gate is on.
		StorageLocation: c.snapshotsBucket,
		// MEMORY is the default: an environment comes back from a suspend
		// with its processes. It is also the server default, but the API
		// schema marks the field required, so say it explicitly.
		PreferredFidelity: ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
	}
	if f, ok := snapshotFidelities[c.snapshotFidelity]; ok {
		sc.PreferredFidelity = f
	}
	if m, ok := goldenSnapshotModes[c.goldenSnapshot]; ok {
		sc.GoldenSnapshotConfig = &ateapipb.GoldenSnapshotConfig{Mode: m}
	}
	return sc
}

// wakeupTimeoutSeconds returns the probe timeout the template carries.
func (c *templateConfig) wakeupTimeoutSeconds() int32 {
	d := c.wakeupTimeout
	if d == 0 {
		d = substrateWakeupTimeout
		if len(c.sidecarReadyz) > 0 {
			d = sidecarWakeupTimeout
		}
	}
	return int32(d / time.Second)
}

// validateWakeupTimeout checks --wakeup-timeout against Substrate's bounds:
// whole seconds from 1 s to 1 h. Zero means the default.
func (c *templateConfig) validateWakeupTimeout() error {
	d := c.wakeupTimeout
	if d == 0 {
		return nil
	}
	if d < time.Second || d > maxWakeupTimeout || d%time.Second != 0 {
		return fmt.Errorf("--wakeup-timeout %s: want whole seconds from 1s to %s", d, maxWakeupTimeout)
	}
	return nil
}

// runtimeLayer is a parsed --layer value.
type runtimeLayer struct {
	name, image, mountPath string
}

// parseLayer parses "name=image@sha256:...=/mount/path". The image reference
// carries no '=' and the mount path is absolute, so splitting on the first two
// '=' is unambiguous.
func parseLayer(v string) (runtimeLayer, error) {
	parts := strings.SplitN(v, "=", 3)
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return runtimeLayer{}, fmt.Errorf("--layer %q: want name=image@sha256:...=/mount/path", v)
	}
	l := runtimeLayer{name: parts[0], image: parts[1], mountPath: parts[2]}
	if l.name == apiservice.GuestVolumeName {
		return runtimeLayer{}, fmt.Errorf("--layer %q: the name %q is reserved for the guest", v, apiservice.GuestVolumeName)
	}
	if _, err := ate.ImageDigest(l.image); err != nil {
		return runtimeLayer{}, fmt.Errorf("--layer %q: %w", l.name, err)
	}
	if !strings.HasPrefix(l.mountPath, "/") || l.mountPath == apiservice.GuestMountPath {
		return runtimeLayer{}, fmt.Errorf("--layer %q: mount path must be absolute and not %s", l.name, apiservice.GuestMountPath)
	}
	return l, nil
}

// parseLayers parses and cross-checks every --layer value.
func parseLayers(values []string) ([]runtimeLayer, error) {
	var layers []runtimeLayer
	names, mounts := map[string]bool{}, map[string]bool{}
	for _, v := range values {
		l, err := parseLayer(v)
		if err != nil {
			return nil, err
		}
		if names[l.name] || mounts[l.mountPath] {
			return nil, fmt.Errorf("--layer %q: duplicate name or mount path", v)
		}
		names[l.name], mounts[l.mountPath] = true, true
		layers = append(layers, l)
	}
	return layers, nil
}

// Bounds on --cpu and --memory. Substrate v0.6.0 carries the limits as
// integer millicores and bytes and requires only that each is non-zero, so
// these are env's own: the minimum keeps a typo such as 512m (millibytes)
// from rendering as one byte, and the maximum keeps the integers in range.
var (
	minCPULimit    = resource.MustParse("1m")
	maxCPULimit    = resource.MustParse("999.999")
	minMemoryLimit = resource.MustParse("1Mi")
	maxMemoryLimit = resource.MustParse("9223372036854775807") // an int64 byte count
)

// validateResources checks --cpu and --memory the way Substrate validates
// resources.limits. An empty value means the default.
func (c *templateConfig) validateResources() error {
	for _, l := range []struct {
		flag, value string
		min, max    resource.Quantity
	}{{"--cpu", c.cpu, minCPULimit, maxCPULimit}, {"--memory", c.memory, minMemoryLimit, maxMemoryLimit}} {
		if l.value == "" {
			continue
		}
		q, err := resource.ParseQuantity(l.value)
		if err != nil {
			return fmt.Errorf("%s %q is not a Kubernetes quantity (e.g. 2, 500m, 4Gi): %w", l.flag, l.value, err)
		}
		if q.Cmp(l.min) < 0 {
			return fmt.Errorf("%s %q is below %s, the smallest limit", l.flag, l.value, l.min.String())
		}
		if q.Cmp(l.max) > 0 {
			return fmt.Errorf("%s %q is above the maximum of %s", l.flag, l.value, l.max.String())
		}
	}
	return nil
}

// addCapabilityNames are the capabilities that Substrate lets a container
// add, sorted. It is a copy of AllowedAddCapabilities in Substrate's
// internal/resources/validate.go at v1.1.0 (16a64bfc), the pin in go.mod: the
// package is internal, thus this file cannot import it. Update the list with
// the pin. The names have no CAP_ prefix and Substrate compares them exactly.
var addCapabilityNames = []string{
	"AUDIT_WRITE",
	"CHOWN",
	"DAC_OVERRIDE",
	"FOWNER",
	"FSETID",
	"KILL",
	"NET_BIND_SERVICE",
	"SETFCAP",
	"SETGID",
	"SETPCAP",
	"SETUID",
	"SYS_CHROOT",
}

// validateCapabilities checks each --add-capability value against
// addCapabilityNames, thus a template that Substrate rejects at create fails
// here. It accepts only the exact name, as Substrate does: it does not change
// "CAP_SETUID" or "setuid" to "SETUID", because the template then holds what
// the caller wrote, and the error says how to write it. A repeated name is not
// an error: Substrate has no rule against it, and buildTemplate writes the
// name once.
func (c *templateConfig) validateCapabilities() error {
	accepted := strings.Join(addCapabilityNames, ", ")
	for _, name := range c.addCapabilities {
		if !slices.Contains(addCapabilityNames, name) {
			if fixed := strings.TrimPrefix(strings.ToUpper(name), "CAP_"); slices.Contains(addCapabilityNames, fixed) {
				return fmt.Errorf("--add-capability %q: write it as %s, in upper case without the CAP_ prefix; Substrate accepts %s", name, fixed, accepted)
			}
			return fmt.Errorf("--add-capability %q: Substrate does not let a container add it; it accepts %s", name, accepted)
		}
	}
	return nil
}

// validateEnv checks the --env and --sidecar-env flags before anything is
// built.
func (c *templateConfig) validateEnv() error {
	_, err := c.containerEnv()
	return err
}

// containerEnv returns the container env vars of --env and --sidecar-env.
// A --sidecar-env NAME becomes sidecarenv.Prefix+NAME. A name in both flags
// is an error, because the sidecar would get two values; so is --env with the
// prefix, because the guest would take it from the commands it starts, and
// --sidecar-env without --sidecar, because nothing would get it.
func (c *templateConfig) containerEnv() ([]*ateapipb.EnvVar, error) {
	env, err := parseEnv("--env", false, c.env)
	if err != nil {
		return nil, err
	}
	names := map[string]bool{}
	for _, e := range env {
		if strings.HasPrefix(e.GetName(), sidecarenv.Prefix) {
			return nil, fmt.Errorf("--env %s: the prefix %s is reserved for --sidecar-env", e.GetName(), sidecarenv.Prefix)
		}
		names[e.GetName()] = true
	}
	sidecarEnv, err := parseEnv("--sidecar-env", true, c.sidecarEnv)
	if err != nil {
		return nil, err
	}
	if len(sidecarEnv) > 0 && len(c.sidecars) == 0 {
		return nil, errors.New("--sidecar-env needs a --sidecar to give it to")
	}
	for _, e := range sidecarEnv {
		if names[e.GetName()] {
			return nil, fmt.Errorf("%s is given with both --env and --sidecar-env", e.GetName())
		}
		env = append(env, &ateapipb.EnvVar{Name: sidecarenv.Prefix + e.GetName(), Value: e.GetValue()})
	}
	return env, nil
}

func (c *templateConfig) resolveImages() error {
	if c.guestImage == "" {
		return errors.New(`--guest-image is required when ate-env is built from source; release
binaries default it to the ate-env-guest image published with the release
(see docs/release.md), or build and push your own with make images`)
	}
	if c.rootfsImage != "" {
		if _, err := ate.ImageDigest(c.rootfsImage); err != nil {
			return fmt.Errorf("--rootfs-image: %w", err)
		}
		if _, err := ate.ImageDigest(c.guestImage); err != nil {
			return fmt.Errorf("--guest-image must be digest-pinned to be mounted as an image volume: %w", err)
		}
	}
	if _, err := parseLayers(c.layers); err != nil {
		return err
	}
	for _, s := range c.sidecars {
		argv := strings.Fields(s)
		if len(argv) == 0 || !strings.HasPrefix(argv[0], "/") {
			return fmt.Errorf("--sidecar %q: want an absolute binary path followed by its arguments", s)
		}
	}
	for _, u := range c.sidecarReadyz {
		if !strings.HasPrefix(u, "http://") && !strings.HasPrefix(u, "https://") {
			return fmt.Errorf("--sidecar-readyz %q: want an http(s) URL", u)
		}
	}
	return nil
}

func newManifestCommand() *cobra.Command {
	mCfg := manifestConfig{}
	var nodeSelector commaStringsFlag
	var defaultEgressPolicyFile string
	var apiAuthzPolicyFile string
	var apiOIDCConfigFile string

	cmd := &cobra.Command{
		Use:   "manifest",
		Short: "Generate Kubernetes manifests to deploy the system",
		Long: `Manifest generates Kubernetes manifests for everything environments need on
a cluster that already runs the Agent Substrate system: the target
namespace, a WorkerPool of pre-warmed workers (or one WorkerPool per
placement domain with --domains), and the ate-env-api service. It prints
YAML to stdout without touching the cluster; apply it with kubectl.

ate-env-api requires a bearer token from its callers, read from the Secret
--auth-token-secret names (key token). Create that Secret once, in the
namespace this manifest creates, with
"ate-env manifest auth-secret | kubectl create -f -"; ate-env-api starts when
the Secret exists. --insecure-no-auth deploys without the token.

ate-env-api serves TLS on --api-port with a podcert certificate for
ate-env-api.<namespace>.svc (--api-tls=podcert, the default), or with a
kubernetes.io/tls Secret (--api-tls=secret). Clients dial https:// and trust
the servicedns ClusterTrustBundle or the Secret's CA. --api-tls=off serves
plaintext.

To generate the Substrate ActorTemplate manifest (for kubectl-ate), use
the "template" subcommand: ate-env manifest template. To render WorkerPool
manifests alone (for example, additional node pools), use:
ate-env manifest workerpool`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := mCfg.resolveAuth(cmd.Flags().Changed("auth-token-secret")); err != nil {
				return err
			}
			if err := mCfg.checkAuthTokensSecret(cmd.Flags().Changed("auth-tokens-secret")); err != nil {
				return err
			}
			if err := mCfg.checkPortCapabilitySecret(cmd.Flags().Changed("api-port-capability-secret")); err != nil {
				return err
			}
			if err := mCfg.validateTelemetry(); err != nil {
				return err
			}
			if err := mCfg.resolveWorkerPools(cmd, nodeSelector); err != nil {
				return err
			}
			if err := mCfg.resolveImages(); err != nil {
				return err
			}
			if err := mCfg.validateNetworkPolicy(cmd.Flags().Changed); err != nil {
				return err
			}
			if err := mCfg.validateAPITLS(); err != nil {
				return err
			}
			mCfg.egressPolicyCacheTTLSet = cmd.Flags().Changed("egress-policy-cache-ttl")
			if mCfg.egressPolicyCacheTTL < 0 {
				return fmt.Errorf("--egress-policy-cache-ttl %s: want 0 or more", mCfg.egressPolicyCacheTTL)
			}
			mCfg.routerPoolSizeSet = cmd.Flags().Changed("router-pool-size")
			if mCfg.routerPoolSize < 0 {
				return fmt.Errorf("--router-pool-size %d: want 0 or more", mCfg.routerPoolSize)
			}
			mCfg.reactiveWakeSet = cmd.Flags().Changed("reactive-wake")
			if mCfg.wakeNoCapacityGrace < 0 {
				return fmt.Errorf("--wake-no-capacity-grace %s: want 0 or more", mCfg.wakeNoCapacityGrace)
			}
			if mCfg.derivedTemplatesPerAtespace < 0 {
				return fmt.Errorf("--api-derived-templates-per-atespace %d: want 0 or more", mCfg.derivedTemplatesPerAtespace)
			}
			if mCfg.maxSnapshotsPerAtespace < 0 {
				return fmt.Errorf("--max-snapshots-per-atespace %d: want 0 or more", mCfg.maxSnapshotsPerAtespace)
			}
			if err := mCfg.validateTemplateGC(cmd.Flags().Changed); err != nil {
				return err
			}
			if _, err := hostcheck.New(mCfg.allowedHosts); err != nil {
				return fmt.Errorf("--api-allowed-hosts: %w", err)
			}
			if mCfg.portProxyHostSuffix != "" {
				// The names that callers use for the API, as far as the
				// manifest knows them: ate-env-api checks again at start with
				// the cluster's own DNS domain.
				apiHosts := portproxy.APIHosts(hostcheck.ServiceHosts(apiName, mCfg.namespace, "cluster.local"), mCfg.allowedHosts)
				if _, err := portproxy.CheckHostSuffix(mCfg.portProxyHostSuffix, apiHosts); err != nil {
					return fmt.Errorf("--port-proxy-host-suffix: %w", err)
				}
			}
			if defaultEgressPolicyFile != "" {
				policy, err := readDefaultEgressPolicy(defaultEgressPolicyFile)
				if err != nil {
					return err
				}
				mCfg.defaultEgressPolicy = policy
			}
			var authzHasAnonymous bool
			if cmd.Flags().Changed("api-authz-policy-file") {
				if apiAuthzPolicyFile == "" {
					return errors.New("--api-authz-policy-file is empty; omit it to deploy without an authorization policy")
				}
				policy, hasAnon, err := readAuthzPolicy(apiAuthzPolicyFile)
				if err != nil {
					return err
				}
				mCfg.authzPolicy = policy
				authzHasAnonymous = hasAnon
			}
			if err := mCfg.checkAPIAuthn(cmd.Flags().Changed("api-client-ca"), cmd.Flags().Changed("api-oidc-config-file")); err != nil {
				return err
			}
			if cmd.Flags().Changed("api-oidc-config-file") {
				if err := mCfg.readOIDCConfig(apiOIDCConfigFile); err != nil {
					return err
				}
			}
			if err := mCfg.validateNetworkPolicyPeers(cmd.Flags().Changed); err != nil {
				return err
			}
			if err := writeManifests(cmd.OutOrStdout(), buildManifests(mCfg)); err != nil {
				return err
			}
			if mCfg.routerTLS {
				fmt.Fprintf(cmd.ErrOrStderr(), "note: ate-env-api presents %s to the atenet router; install Substrate with that ID in the router's ingress allow-list (ate-setup: ATE_INGRESS_ALLOWED_SPIFFE_IDS)\n",
					routertls.SPIFFEID(mCfg.namespace, apiName))
			}
			if mCfg.networkPolicy {
				fmt.Fprint(cmd.ErrOrStderr(), networkPolicyNote)
			}
			if suffix := strings.TrimSpace(mCfg.portProxyHostSuffix); suffix != "" && mCfg.apiTLS == apiTLSPodcert {
				fmt.Fprintf(cmd.ErrOrStderr(), "note: --port-proxy-host-suffix %s with --api-tls=podcert serves a certificate for %s.%s.svc only; hostname requests for *.%s fail TLS name checks unless you pass --api-tls=secret with a certificate for its names or terminate TLS at a proxy in front\n",
					suffix, apiName, mCfg.namespace, suffix)
			}
			if mCfg.insecureNoAuth && len(mCfg.authzPolicy) > 0 && !authzHasAnonymous {
				fmt.Fprintf(cmd.ErrOrStderr(), "note: --insecure-no-auth authenticates every caller as %s, and --api-authz-policy-file does not bind %s; every gRPC call to this deployment gets PermissionDenied until the policy binds %s\n",
					apiservice.PrincipalAnonymous, apiservice.PrincipalAnonymous, apiservice.PrincipalAnonymous)
			}
			return nil
		},
	}

	cmd.Flags().StringVar(&mCfg.namespace, "namespace", apiservice.DefaultNamespace, "Kubernetes namespace to deploy into")
	cmd.Flags().StringVar(&mCfg.template, "template", apiservice.DefaultTemplate, "ActorTemplate name")
	cmd.Flags().StringVar(&mCfg.workerImage, "worker-image", "", "digest-pinned worker image for the worker pool, e.g. ateworker-gvisor built from the Substrate repo")
	cmd.Flags().StringVar(&mCfg.workerImage, "ateom-image", "", "alias for --worker-image, kept from before Substrate renamed ateom to ateworker")
	cmd.Flags().StringVar(&mCfg.apiImage, "api-image", defaultAPIImage, imageDefaultHelp("digest-pinned ate-env-api image for the API service; it must run as a numeric non-root uid, or the pod fails at container create (runAsNonRoot)", defaultAPIImage))
	cmd.Flags().Int32Var(&mCfg.apiReplicas, "api-replicas", 1, "number of API service replicas")
	cmd.Flags().Int32Var(&mCfg.apiPort, "api-port", 7777, "port the ate-env-api service listens on")
	cmd.Flags().StringVar(&mCfg.authTokenSecret, "auth-token-secret", defaultAuthTokenSecret, "Kubernetes Secret (key 'token') mounted into ate-env-api; its value is the bearer token ate-env-api requires from callers. Create it with 'ate-env manifest auth-secret'")
	cmd.Flags().StringVar(&mCfg.authTokensSecret, "auth-tokens-secret", "", "Kubernetes Secret in --namespace whose key '"+authTokensSecretKey+"' holds ate-env-api's named tokens, one '<name>: <token>' line per caller, each authenticating as token:<name>. The manifest mounts that key read-only as a directory, so an update to the Secret reaches the pod, and passes -auth-tokens-file. Works next to --auth-token-secret, and refuses --insecure-no-auth. Omit it (the default) to deploy without named tokens")
	cmd.Flags().BoolVar(&mCfg.insecureNoAuth, "insecure-no-auth", false, "deploy ate-env-api without a caller token, and pass it -insecure-no-auth: anyone who can reach its Service can create environments, run commands in them and reach their ports")
	cmd.Flags().StringVar(&mCfg.apiTLS, "api-tls", apiTLSPodcert, "where ate-env-api's serving certificate comes from: podcert (the default) projects a servicedns.podcert.ate.dev/identity certificate for <service>.<namespace>.svc (needs --api-router-tls), secret mounts the kubernetes.io/tls Secret of --api-tls-secret (cert-manager writes one), and off serves plaintext and passes -insecure-plaintext. With podcert or secret, clients must dial TLS and the readiness probe uses HTTPS")
	cmd.Flags().StringVar(&mCfg.apiTLSSecret, "api-tls-secret", "", "kubernetes.io/tls Secret in --namespace whose tls.crt and tls.key ate-env-api serves with --api-tls=secret; ate-env-api reloads them when the kubelet updates the mounted files")
	cmd.Flags().StringVar(&apiAuthzPolicyFile, "api-authz-policy-file", "", "local YAML or JSON file with the per-caller authorization policy of ate-env-api (bindings of members to atespaces). The manifest checks it as ate-env-api does at start, carries it in the ConfigMap "+authzPolicyConfigMap+", mounts it read-only as a directory without subPath, and passes -authz-policy-file. It adds no pod annotation: ate-env-api reloads the file when the kubelet updates the ConfigMap. A file that ate-env-api would refuse, or one larger than a ConfigMap holds (1 MiB), is an error. A file larger than about 256 KiB needs 'kubectl apply --server-side', because client-side apply copies the ConfigMap into an annotation limited to 256 KiB. When binding other atespaces, also widen --list-environments-atespaces and --port-proxy-atespaces. Turning it off later leaves the object: kubectl -n <namespace> delete configmap "+authzPolicyConfigMap+". Limits: docs/security/threat-model.md")
	cmd.Flags().StringVar(&mCfg.apiClientCA, "api-client-ca", "", "trust bundle for the client certificates of ate-env-api's callers: podidentity projects the "+podidentitySigner+" ClusterTrustBundle and passes it to -tls-client-ca-file, so a caller pod that presents its pod identity certificate authenticates as mtls:<its SPIFFE ID>. Needs --api-tls podcert or secret and --api-authz-policy-file. Omit it (the default) to leave mTLS off")
	cmd.Flags().StringVar(&apiOIDCConfigFile, "api-oidc-config-file", "", "local YAML file of OIDC providers for ate-env-api (jwtProviders: name, issuer, audiences, certificateAuthorityFile, discoveryTokenFile). The manifest checks it as ate-env-api does at start, fetches no discovery document, carries it in the ConfigMap "+oidcConfigMap+", mounts it read-only, passes -oidc-config-file, and puts its SHA-256 in the pod annotation "+oidcConfigHashAnnotation+", because ate-env-api reads the file once at start: a changed file restarts the pods. A provider whose discoveryTokenFile is "+oidcDiscoveryTokenFile+" also gets a projected ServiceAccount token there, the namespace's kube-root-ca.crt at "+oidcDiscoveryCAFile+", and a ClusterRoleBinding of "+issuerDiscoveryClusterRole+" to the ate-env-api ServiceAccount, for an issuer that the cluster's API server serves; such a provider must name both files. Needs --api-authz-policy-file, and refuses --insecure-no-auth. With --network-policy, cluster-issuer providers need --network-policy-kube-api and external providers need --network-policy-oidc-issuer. Turning it off later leaves the objects: kubectl -n <namespace> delete configmap "+oidcConfigMap+", and kubectl delete clusterrolebinding <namespace>:"+apiName+"-issuer-discovery")
	cmd.Flags().StringVar(&mCfg.portCapabilitySecret, "api-port-capability-secret", "", "Kubernetes Secret in --namespace whose key '"+portCapabilitySecretKey+"' holds the keys that sign and verify v2 port capabilities. The manifest mounts that key read-only as a directory without subPath, so a rotation of the Secret reaches the pod, and passes -port-capability-key-file. Create the Secret with 'ate-env manifest port-capability-secret' before the deploy: the pod does not start without it. Refuses --insecure-no-auth. Omit it (the default) to deploy without v2 port capabilities")
	cmd.Flags().StringVar(&mCfg.listAtespaces, "list-environments-atespaces", "", "comma-separated atespaces whose environments ate-env-api's ListEnvironments returns, or * for any (defaults to ate-env)")
	cmd.Flags().DurationVar(&mCfg.egressPolicyCacheTTL, "egress-policy-cache-ttl", 0, "render ate-env-api's --egress-policy-cache-ttl: the TTL of the egress gateway's policy cache (Substrate's --egress-policy-cache-ttl), which the wait of SetEnvironmentEgressPolicy uses. Unset leaves the server's default, 10s, Substrate's default")
	cmd.Flags().IntVar(&mCfg.routerPoolSize, "router-pool-size", 0, "render ate-env-api's -router-pool-size: the number of gRPC connections it keeps to the atenet router and shares between guest calls; 0 opens one connection per guest call. Unset leaves the choice to the server: ATE_ENV_ROUTER_POOL_SIZE when set, else 0")
	cmd.Flags().BoolVar(&mCfg.reactiveWake, "reactive-wake", false, "render ate-env-api's -reactive-wake: skip the wake probe before most guest calls to an environment that ate-env-api has cached as awake. After a suspend outside that ate-env-api replica, the first SignalProcess, or StartProcess to an older guest (except pre-guest AssignWorker prerequisite errors, which wake and retry), returns Unavailable. Unset leaves the choice to the server: ATE_ENV_REACTIVE_WAKE when set, else false. Limits: docs/security/threat-model.md")
	cmd.Flags().DurationVar(&mCfg.wakeNoCapacityGrace, "wake-no-capacity-grace", 0, "render ate-env-api's -wake-no-capacity-grace: fail a guest call with ResourceExhausted (trailer ate-env-start-failure: no-capacity) once the router has said for this long that no worker has room for the environment, instead of waiting the whole wake budget. Set it on a pool where a full pool is a normal state, for example one actor per worker, and keep it shorter than the wake budget. Unset or 0 renders nothing, which leaves the server's default: keep waiting")
	cmd.Flags().IntVar(&mCfg.derivedTemplatesPerAtespace, "api-derived-templates-per-atespace", 0, "render ate-env-api's --derived-templates-per-atespace: soft limit on derived ActorTemplates (without delete_time) per atespace before CreateEnvironment, EnsureImageTemplate or WarmImage refuses to create a new one with ResourceExhausted (no ate-env-start-failure trailer). Unset or 0 renders nothing, which leaves the server's default: no limit. Limits: docs/security/threat-model.md")
	cmd.Flags().IntVar(&mCfg.maxSnapshotsPerAtespace, "max-snapshots-per-atespace", 0, "render ate-env-api's -max-snapshots-per-atespace: soft limit on non-golden Substrate tags per atespace before CreateSnapshot or a tag-creating ForkEnvironment refuses with ResourceExhausted (ForkEnvironment with source_snapshot is not blocked). Works with or without --environment-metadata. Unset or 0 renders nothing, which leaves the server's default: no limit. Limits: docs/security/threat-model.md")
	cmd.Flags().DurationVar(&mCfg.templateGCIdle, "api-template-gc-idle", 0, "render ate-env-api's --template-gc-idle: delete unused derived ActorTemplates whose effective last use is older than this duration (at least 1h). Needs --environment-metadata and adds no Kubernetes Role verb. The Substrate token needs global ListActorTemplates and ListTags permissions (global viewer) and DeleteActorTemplate in each swept atespace (atespace editor). Unset or 0 renders nothing, which leaves the sweep off. Limits: docs/security/threat-model.md")
	cmd.Flags().DurationVar(&mCfg.templateGCFailedIdle, "api-template-gc-failed-idle", apiservice.DefaultTemplateGCFailedIdle, "render ate-env-api's --template-gc-failed-idle: idle threshold for failed and stuck derived ActorTemplates (at least 20m). Needs --api-template-gc-idle. Unset leaves the server's default, 1h")
	cmd.Flags().BoolVar(&mCfg.templateGCDryRun, "api-template-gc-dry-run", false, "render ate-env-api's --template-gc-dry-run: log and count each derived ActorTemplate the sweep would delete, clear its marks, and delete no template and no record. Needs --api-template-gc-idle")
	cmd.Flags().StringVar(&defaultEgressPolicyFile, "default-egress-policy-file", "", "local file with the default egress policy of ate-env-api, as the protobuf JSON of an EgressPolicy: the policy of each environment created without egress_policy. The manifest carries the file in a ConfigMap, mounts it into ate-env-api and passes it as --default-egress-policy-file; a changed file restarts the Deployment when the manifest is applied. A file that ate-env-api would refuse, or one larger than a ConfigMap holds (1 MiB), is an error. A file larger than about 256 KiB needs 'kubectl apply --server-side', because client-side apply copies the ConfigMap into an annotation limited to 256 KiB. The policy applies to every such environment in every atespace, and the code in an environment can send data to each host the policy allows: name the hosts tasks install from, and avoid *. Limits: docs/security/threat-model.md")
	cmd.Flags().BoolVar(&mCfg.environmentMetadata, "environment-metadata", false, "let ate-env-api keep environment and snapshot labels, deadlines, and snapshot deletion records, which Substrate has no field for, in ConfigMaps in its namespace (--environment-store=configmaps; also turns on snapshot_policy, deferred DeleteSnapshot, and automatic cleanup of ephemeral fork-* tags). This gives ate-env-api what it does not have by default: the Kubernetes API token in its pod, and a Role to list, watch, create, update and delete the ConfigMaps of the namespace. Limits: docs/security/threat-model.md")
	cmd.Flags().StringVar(&mCfg.portProxyAtespaces, "port-proxy-atespaces", "", "comma-separated atespaces whose environments ate-env-api's port proxy forwards to, or * for any (defaults to ate-env)")
	cmd.Flags().StringVar(&mCfg.portProxyHostSuffix, "port-proxy-host-suffix", "", "domain of two labels or more that turns on the hostname form of ate-env-api's port proxy: <port>-<id>.<domain> and <port>-<id>.<atespace>.<domain> reach an environment port; the manifest renders no Ingress, DNS record or certificate for it (off when empty)")
	cmd.Flags().StringSliceVar(&mCfg.allowedHosts, "api-allowed-hosts", nil, "extra host names that HTTP clients may use to reach ate-env-api, e.g. an internal load balancer name (a leading *. allows the names below it); the Service's in-cluster names, in the cluster's own DNS domain, IP addresses and localhost are always allowed")
	cmd.Flags().BoolVar(&mCfg.routerTLS, "api-router-tls", true, "mount the pod identity certificate and the servicedns trust bundle into ate-env-api and dial the atenet router's TLS listeners, the only ones Substrate serves since v0.6.0; the API's SPIFFE ID must then be in the router's --ingress-allowed-spiffe-ids. It also passes -ateapi-ca-file with that bundle, so ate-env-api verifies the control plane's certificate. Off, the API dials the plaintext addresses, which only the test fakes serve, and does not verify the control plane's certificate")
	cmd.Flags().StringVar(&mCfg.workerPool, "workerpool", "", "WorkerPool name (defaults to <template>-workerpool)")
	cmd.Flags().Int32Var(&mCfg.replicas, "replicas", 5, "number of pre-warmed worker pods (per domain pool when --domains is set)")
	cmd.Flags().IntVar(&mCfg.domains, "domains", 0, "number of placement-domain WorkerPools to render instead of one shared pool (ate-env/domain=d0..d<n-1>, each with --replicas workers and matching spec.template.nodeSelector)")
	cmd.Flags().Var(&nodeSelector, "node-selector", "node label a worker pod's node must carry (spec.template.nodeSelector), key=value; repeat the flag or separate with commas")
	cmd.Flags().BoolVar(&mCfg.enableTracing, "enable-tracing", false, "run ate-env-api with --enable-tracing, exporting OpenTelemetry traces over OTLP/gRPC")
	cmd.Flags().StringVar(&mCfg.otlpEndpoint, "otlp-endpoint", "", "OTLP/gRPC collector endpoint for ate-env-api's traces, set as OTEL_EXPORTER_OTLP_ENDPOINT, e.g. http://otel-collector.observability:4317")
	cmd.Flags().BoolVar(&mCfg.otlpInsecure, "otlp-insecure", false, "set OTEL_EXPORTER_OTLP_INSECURE=true: talk to the collector in plaintext")
	cmd.Flags().Int32Var(&mCfg.metricsPort, "metrics-port", 0, "port ate-env-api serves Prometheus metrics on (--metrics-listen-addr), exposed on the container and the Service as \"metrics\" with prometheus.io scrape annotations; 0 leaves metrics off. The metrics listener has no authentication and no Host check")
	cmd.Flags().BoolVar(&mCfg.podMonitoring, "pod-monitoring", false, "add a PodMonitoring (monitoring.googleapis.com/v1) that has Google Cloud Managed Service for Prometheus scrape the metrics port every "+podMonitoringInterval+"; needs --metrics-port and Managed Prometheus on the cluster. The pod keeps its prometheus.io annotations, so a cluster that also runs an annotation-based scraper scrapes the port twice")
	cmd.Flags().BoolVar(&mCfg.networkPolicy, "network-policy", false, "add a NetworkPolicy, ate-env-api, that admits only what the other flags turn on: TCP to the API port from any source (see --network-policy-ingress-namespaces) and to --metrics-port from any source, and egress to ate-api-server's 443 and the atenet router's https and connect-tls ports in ate-system, DNS on port 53 to any destination, the Kubernetes API (--network-policy-kube-api) with --environment-metadata or a cluster-issuer OIDC provider, external OIDC issuers (--network-policy-oidc-issuer) with an external provider in --api-oidc-config-file, and the --otlp-endpoint port to any destination with --enable-tracing; an endpoint on 443 thus opens 443 to every destination. A policy matches the pod port after Service DNAT, so the collector's Service port must equal its pod port. It needs --api-router-tls, and an --otlp-endpoint that names a port and that net/url.Parse accepts. It takes effect only where the network plugin enforces NetworkPolicy. Turning it off later leaves the object: kubectl -n <namespace> delete networkpolicy ate-env-api")
	cmd.Flags().Var((*commaStringsFlag)(&mCfg.networkPolicyIngressNamespaces), "network-policy-ingress-namespaces", "with --network-policy, admit the API port only from pods in these namespaces (comma-separated or repeated) that are not worker pods (label ate.dev/worker-pool); this blocks a Gateway, Ingress or LoadBalancer in front of the API, which reaches the pod from outside the cluster")
	cmd.Flags().Var((*commaStringsFlag)(&mCfg.networkPolicyKubeAPIValues), "network-policy-kube-api", "with --network-policy and --environment-metadata or a cluster-issuer provider in --api-oidc-config-file, required: an address of the Kubernetes API endpoints (kubectl get endpointslice kubernetes -n default) as IP:port, CIDR:port, [IPv6]:port or [IPv6 CIDR]:port, e.g. 10.0.0.2:443 on GKE or 172.18.0.2:6443 on Kind (comma-separated or repeated). Render the policy again when the endpoints change")
	cmd.Flags().Var((*commaStringsFlag)(&mCfg.networkPolicyOIDCIssuerValues), "network-policy-oidc-issuer", "with --network-policy and an external provider in --api-oidc-config-file, required: an address of each OIDC issuer and jwks_uri endpoint as IP:port, CIDR:port, [IPv6]:port or [IPv6 CIDR]:port, e.g. 203.0.113.10:443 (comma-separated or repeated). Render the policy again when the endpoints change")

	cmd.AddCommand(newManifestTemplateCommand())
	cmd.AddCommand(newManifestWorkerPoolCommand())
	cmd.AddCommand(newManifestAccessPolicyCommand())
	cmd.AddCommand(newManifestAuthSecretCommand())
	cmd.AddCommand(newManifestPortCapabilitySecretCommand())
	cmd.AddCommand(newManifestReporterCommand())
	cmd.AddCommand(newManifestCollectorCommand())

	return cmd
}

func newManifestWorkerPoolCommand() *cobra.Command {
	cfg := manifestConfig{}
	var nodeSelector commaStringsFlag

	cmd := &cobra.Command{
		Use:   "workerpool",
		Short: "Generate Substrate WorkerPool manifest(s)",
		Long: `Workerpool prints the Kubernetes WorkerPool manifest(s) without the
Namespace or ate-env-api objects. Without --domains it prints one WorkerPool
carrying ate-env/workerpool=<workerpool>.

With --domains N it prints N placement-domain WorkerPools (<workerpool>-d0 ..
<workerpool>-d<N-1>). Each pool carries both ate-env/workerpool=<workerpool>
(so one base ActorTemplate selects all domains and bakes one shared golden
snapshot per image) and ate-env/domain=d<i> in metadata.labels, plus
spec.template.nodeSelector matching ate-env/domain=d<i>. Label target nodes
with "kubectl label node <node> ate-env/domain=d<i>".

For heterogeneous node pools that share one base ActorTemplate with different
replica counts or node selectors, run workerpool once per node pool and advance
--domain-offset:

  ate-env manifest workerpool --workerpool default-template-workerpool --worker-image <image> \
    --domains 51 --replicas 32 --node-selector cloud.google.com/gke-nodepool=big-workers | kubectl apply -f -
  ate-env manifest workerpool --workerpool default-template-workerpool --worker-image <image> \
    --domains 300 --domain-offset 51 --replicas 8 --node-selector cloud.google.com/gke-nodepool=fast-workers | kubectl apply -f -

Note: per-domain WorkerPools are a client-side workaround while Substrate's
WorkerPoolSyncer copies only WorkerPool metadata.labels onto Worker.labels and
ignores node identity.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := cfg.resolveWorkerPools(cmd, nodeSelector); err != nil {
				return err
			}
			if err := checkWorkerImage(cfg.workerImage); err != nil {
				return err
			}
			pools := buildWorkerPools(cfg)
			objs := make([]any, len(pools))
			for i, p := range pools {
				objs[i] = p
			}
			return writeManifests(cmd.OutOrStdout(), objs)
		},
	}

	cmd.Flags().StringVar(&cfg.namespace, "namespace", apiservice.DefaultNamespace, "Kubernetes namespace of the WorkerPool(s)")
	cmd.Flags().StringVar(&cfg.template, "template", apiservice.DefaultTemplate, "ActorTemplate name used to default --workerpool to <template>-workerpool")
	cmd.Flags().StringVar(&cfg.workerPool, "workerpool", "", "shared ate-env/workerpool label value (and pool name or <workerpool>-d<i> prefix; defaults to <template>-workerpool)")
	cmd.Flags().StringVar(&cfg.workerImage, "worker-image", "", "digest-pinned worker image for the worker pool, e.g. ateworker-gvisor built from the Substrate repo")
	cmd.Flags().StringVar(&cfg.workerImage, "ateom-image", "", "alias for --worker-image, kept from before Substrate renamed ateom to ateworker")
	cmd.Flags().Int32Var(&cfg.replicas, "replicas", 5, "number of pre-warmed worker pods (per domain pool when --domains is set)")
	cmd.Flags().IntVar(&cfg.domains, "domains", 0, "number of placement-domain WorkerPools to render instead of one shared pool")
	cmd.Flags().IntVar(&cfg.domainOffset, "domain-offset", 0, "starting domain index for --domains (d<offset>..d<offset+domains-1>; offset + domains <= 10000)")
	cmd.Flags().Var(&nodeSelector, "node-selector", "node label a worker pod's node must carry (spec.template.nodeSelector), key=value; repeat the flag or separate with commas")
	return cmd
}

func newManifestAuthSecretCommand() *cobra.Command {
	namespace := apiservice.DefaultNamespace
	name := defaultAuthTokenSecret
	cmd := &cobra.Command{
		Use:   "auth-secret",
		Short: "Generate the Secret with the bearer token ate-env-api requires from callers",
		Long: `Auth-secret prints a Kubernetes Secret whose key token holds a new random
bearer token (32 bytes, hex). ate-env manifest mounts it into ate-env-api, which
then refuses gRPC, MCP and port-proxy calls without it. Each run prints a new
token, thus create the Secret once and do not apply it again:

  ate-env manifest auth-secret | kubectl create -f -

Callers read the token back from the Secret:

  export SUBSTRATE_ENV_AUTH_TOKEN="$(kubectl -n ate-env get secret ate-env-api-token -o jsonpath='{.data.token}' | base64 -d)"

The ate-env CLI and swebench-loader read SUBSTRATE_ENV_AUTH_TOKEN (or
--auth-token-file); the Python client reads it too, or takes
Client(auth_token=...) or FleetConfig(auth_token=...). To rotate the token,
replace the Secret's value; ate-env-api reads the new value once the kubelet updates the mounted file.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			namespace = strings.TrimSpace(namespace)
			name = strings.TrimSpace(name)
			if namespace == "" {
				return errors.New("--namespace is empty")
			}
			if name == "" {
				return errors.New("--name is empty")
			}
			token, err := newAuthToken()
			if err != nil {
				return err
			}
			return writeManifests(cmd.OutOrStdout(), []any{buildAuthSecret(namespace, name, token)})
		},
	}
	cmd.Flags().StringVar(&namespace, "namespace", namespace, "Kubernetes namespace ate-env-api runs in")
	cmd.Flags().StringVar(&name, "name", name, "Secret name; pass the same value to ate-env manifest --auth-token-secret")
	return cmd
}

func newManifestPortCapabilitySecretCommand() *cobra.Command {
	namespace := apiservice.DefaultNamespace
	name := defaultPortCapabilitySecret
	cmd := &cobra.Command{
		Use:   "port-capability-secret",
		Short: "Generate the Secret with the keys of ate-env-api's v2 port capabilities",
		Long: `Port-capability-secret prints a Kubernetes Secret whose key keys.yaml holds one
new key: 32 random bytes in standard base64 with padding, with an id from the
UTC time of the run and a random suffix. ate-env manifest
--api-port-capability-secret mounts it into ate-env-api as the key of its v2
port capabilities. Each run prints a new key, thus create the Secret once and
do not apply it again:

  ate-env manifest port-capability-secret | kubectl create -f -

To rotate, add the key of a new run to the top of the list in keys.yaml, and
remove the old key after the longest capability TTL in use. Removing a key
revokes every capability it signed. docs/deployment.md gives the steps.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			namespace = strings.TrimSpace(namespace)
			name = strings.TrimSpace(name)
			if namespace == "" {
				return errors.New("--namespace is empty")
			}
			if name == "" {
				return errors.New("--name is empty")
			}
			keys, err := newPortCapabilityKeyFile(time.Now())
			if err != nil {
				return err
			}
			return writeManifests(cmd.OutOrStdout(), []any{buildPortCapabilitySecret(namespace, name, keys)})
		},
	}
	cmd.Flags().StringVar(&namespace, "namespace", namespace, "Kubernetes namespace ate-env-api runs in")
	cmd.Flags().StringVar(&name, "name", name, "Secret name; pass the same value to ate-env manifest --api-port-capability-secret")
	return cmd
}

// newPortCapabilityKeyFile returns the content of a -port-capability-key-file
// with one key: portCapabilityKeyBytes from crypto/rand in standard base64,
// with an id from now in UTC and a random suffix, so the key of another run
// has another id.
func newPortCapabilityKeyFile(now time.Time) (string, error) {
	b := make([]byte, portCapabilityKeyBytes+4)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generating the key: %w", err)
	}
	id := "k-" + now.UTC().Format("20060102-150405") + "-" + hex.EncodeToString(b[portCapabilityKeyBytes:])
	b = b[:portCapabilityKeyBytes]
	return "keys:\n  - id: " + id + "\n    secret: " + base64.StdEncoding.EncodeToString(b) + "\n", nil
}

// buildPortCapabilitySecret returns the Secret that holds ate-env-api's port
// capability keys.
func buildPortCapabilitySecret(namespace, name, keys string) *corev1.Secret {
	return &corev1.Secret{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels:    map[string]string{"app": apiName},
		},
		Type:       corev1.SecretTypeOpaque,
		StringData: map[string]string{portCapabilitySecretKey: keys},
	}
}

// newAuthToken returns a random caller token: authTokenBytes from
// crypto/rand, hex encoded.
func newAuthToken() (string, error) {
	b := make([]byte, authTokenBytes)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generating the token: %w", err)
	}
	return hex.EncodeToString(b), nil
}

// buildAuthSecret returns the Secret that holds ate-env-api's caller token.
func buildAuthSecret(namespace, name, token string) *corev1.Secret {
	return &corev1.Secret{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels:    map[string]string{"app": apiName},
		},
		Type:       corev1.SecretTypeOpaque,
		StringData: map[string]string{authTokenSecretKey: token},
	}
}

func newManifestAccessPolicyCommand() *cobra.Command {
	namespace := apiservice.DefaultNamespace
	var global bool
	cmd := &cobra.Command{
		Use:   "access-policy",
		Short: "Generate the Substrate access policy that lets ate-env-api manage environments",
		Long: `Access-policy prints a Substrate access policy, in the form kubectl-ate reads,
that grants ate-env-api's ServiceAccount the editor role on an atespace.

Substrate enforces authorization by default: ate-env-api then needs editor on
each atespace it creates environments in, and the atespace must exist, because
creating one takes a global owner. As an owner of the atespace (the default
kubectl-ate identity on a stock install), run once for each atespace:

  kubectl ate create atespace ate-env
  ate-env manifest access-policy | kubectl ate create access-policy -a ate-env -f -

An atespace has one policy. If it already has one, add the binding to it with
"kubectl ate get access-policy" and "kubectl ate update access-policy".

With --global the policy grants the global viewer role instead, which
ListPlacementDomains needs to read the workers (and WarmImage to count a
domain's nodes when the request leaves nodes 0). The global policy is one
object for the whole control plane and it holds the owners: merge this binding
into it with "kubectl ate get access-policy" and "kubectl ate update
access-policy"; do not create it over an existing one.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if global {
				return writeProtoYAML(cmd.OutOrStdout(), buildGlobalAccessPolicy(namespace), "global access policy")
			}
			return writeProtoYAML(cmd.OutOrStdout(), buildAccessPolicy(namespace), "access policy")
		},
	}
	cmd.Flags().StringVar(&namespace, "namespace", namespace, "Kubernetes namespace ate-env-api runs in (its ServiceAccount's namespace)")
	cmd.Flags().BoolVar(&global, "global", false, "print the global policy binding (viewer) that lets ate-env-api list workers for ListPlacementDomains")
	return cmd
}

func newManifestTemplateCommand() *cobra.Command {
	tCfg := templateConfig{}

	cmd := &cobra.Command{
		Use:   "template",
		Short: "Generate Substrate ActorTemplate manifest",
		Long: `Generate Substrate ActorTemplate manifest to register with kubectl-ate.
It prints YAML to stdout without touching the cluster.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			for _, f := range []string{"template", "workerpool"} {
				if cmd.Flags().Changed(f) && strings.TrimSpace(cmd.Flags().Lookup(f).Value.String()) == "" {
					return fmt.Errorf("--%s must not be empty; omit it for the default", f)
				}
			}
			tCfg.template = strings.TrimSpace(tCfg.template)
			if tCfg.template == "" {
				tCfg.template = apiservice.DefaultTemplate
			}
			tCfg.workerPool = strings.TrimSpace(tCfg.workerPool)
			if tCfg.workerPool == "" {
				tCfg.workerPool = defaultTemplatePool
			}
			if err := checkWorkerPoolName(tCfg.workerPool); err != nil {
				return err
			}
			if err := tCfg.resolveImages(); err != nil {
				return err
			}
			// An empty --cpu or --memory would silently mean the default.
			for _, f := range []string{"cpu", "memory"} {
				if cmd.Flags().Changed(f) && cmd.Flags().Lookup(f).Value.String() == "" {
					return fmt.Errorf("--%s must not be empty; omit it for the default", f)
				}
			}
			if err := tCfg.validateResources(); err != nil {
				return err
			}
			if err := tCfg.validateWakeupTimeout(); err != nil {
				return err
			}
			if err := tCfg.validateEnv(); err != nil {
				return err
			}
			if err := tCfg.validateCapabilities(); err != nil {
				return err
			}
			// An empty value would silently mean the default.
			for _, f := range []string{"snapshot-fidelity", "golden-snapshot"} {
				if cmd.Flags().Changed(f) && cmd.Flags().Lookup(f).Value.String() == "" {
					return fmt.Errorf("--%s must not be empty; omit it for the default", f)
				}
			}
			if err := tCfg.validateSnapshot(); err != nil {
				return err
			}
			tmpl, err := buildTemplate(tCfg)
			if err != nil {
				return err
			}
			return writeActorTemplate(cmd.OutOrStdout(), tmpl)
		},
	}

	cmd.Flags().StringVar(&tCfg.template, "template", apiservice.DefaultTemplate, "ActorTemplate name")
	cmd.Flags().StringVar(&tCfg.workerPool, "workerpool", "", "WorkerPool the actors run on, selected by its "+workerPoolLabel+" label (defaults to "+defaultTemplatePool+", the pool ate-env manifest creates by default)")
	cmd.Flags().StringVar(&tCfg.atespace, "atespace", apiservice.DefaultAtespace, "Substrate atespace for the ActorTemplate")
	cmd.Flags().StringVar(&tCfg.guestImage, "guest-image", defaultGuestImage, imageDefaultHelp("digest-pinned ate-env-guest image (repo@sha256:...)", defaultGuestImage))
	cmd.Flags().StringSliceVar(&tCfg.guestCommand, "guest-command", []string{"/ko-app/ate-env-guest"}, "guest container entrypoint")
	cmd.Flags().StringVar(&tCfg.snapshotsBucket, "snapshots-bucket", "", "object-storage location for this template's snapshots, e.g. gs://bucket/prefix/; empty (the default) stores them under the cluster's snapshot location. A value needs Substrate's PerTemplateSnapshotLocation preview gate and kubectl-ate --preview to create the template")
	cmd.Flags().StringVar(&tCfg.rootfsImage, "rootfs-image", "", "digest-pinned image to run unmodified; the guest is mounted into it as a read-only image volume at "+apiservice.GuestMountPath)
	cmd.Flags().StringVar(&tCfg.workspace, "workspace", "", "workspace root inside the actor, passed to the guest as -workspace (default: the guest's default)")
	cmd.Flags().StringArrayVar(&tCfg.layers, "layer", nil, "extra runtime mounted as a read-only image volume, as name=image@sha256:...=/mount/path (repeatable)")
	cmd.Flags().StringArrayVar(&tCfg.sidecars, "sidecar", nil, "command the guest starts and keeps running next to itself, an absolute binary path plus arguments, e.g. '/opt/opensandbox/execd --port 44772' (repeatable)")
	cmd.Flags().StringArrayVar(&tCfg.sidecarReadyz, "sidecar-readyz", nil, "URL the actor's readiness waits for, e.g. http://127.0.0.1:44772/ready (repeatable)")
	cmd.Flags().StringVar(&tCfg.cpu, "cpu", defaultActorCPU, "CPU limit of each actor, a Kubernetes quantity such as 1, 500m or 2, at least 1m, rendered as whole millicores (rounded up). Substrate requires one and books it against worker capacity")
	cmd.Flags().StringVar(&tCfg.memory, "memory", defaultActorMemory, "memory limit of each actor, a Kubernetes quantity such as 2Gi, 1Gi or 4Gi, at least 1Mi, rendered as whole bytes (rounded up). Substrate requires one and books it against worker capacity")
	cmd.Flags().DurationVar(&tCfg.wakeupTimeout, "wakeup-timeout", 0, fmt.Sprintf("how long Substrate polls the guest's /readyz at each actor start and resume before it fails the actor, whole seconds from 1s to %s; 0 or unset means the default: %s with --sidecar-readyz, else Substrate's %s", maxWakeupTimeout, sidecarWakeupTimeout, substrateWakeupTimeout))
	cmd.Flags().StringArrayVar(&tCfg.env, "env", nil, "environment variable for the actor's container as NAME=VALUE (repeatable); the guest passes it to sidecars and to each command it starts, e.g. a layer daemon's log level; use --sidecar-env for a secret")
	cmd.Flags().StringArrayVar(&tCfg.sidecarEnv, "sidecar-env", nil, fmt.Sprintf("environment variable that only the --sidecar processes get, as NAME=VALUE (repeatable), e.g. a layer daemon's API key; the container carries it as %sNAME and the guest strips it before it starts anything. Limits: docs/security/threat-model.md", sidecarenv.Prefix))
	cmd.Flags().StringArrayVar(&tCfg.addCapabilities, "add-capability", nil, fmt.Sprintf("Linux capability the actor's container gets on top of Substrate's default set (AUDIT_WRITE, KILL, NET_BIND_SERVICE), e.g. SETUID (repeatable). Accepted names, in upper case without the CAP_ prefix: %s. A daemon that starts processes as another user needs SETUID and SETGID. The capabilities are effective only for a container that runs as root: a process of a non-root image USER has no effective capability. Limits: docs/security/threat-model.md", strings.Join(addCapabilityNames, ", ")))
	cmd.Flags().StringVar(&tCfg.snapshotFidelity, "snapshot-fidelity", "memory", "what a suspend keeps, the template's snapshotConfig.preferredFidelity: memory (processes and files; the environment continues where it stopped) or rootfs (files on the root filesystem only; the environment boots again on the next call, and its processes and the files in a tmpfs such as /tmp are gone). Use rootfs for a workload that cannot take a memory checkpoint. With rootfs the guest gets a new guest boot ID on each such boot, and Env.is_alive (Python) and Env.IsAlive (Go) then report the environment as lost. A template that ate-env-api already derived from this one keeps its own setting")
	cmd.Flags().StringVar(&tCfg.goldenSnapshot, "golden-snapshot", "", "enabled or disabled: the template's snapshotConfig.goldenSnapshotConfig.mode. With disabled, Substrate makes no golden snapshot of the template, and each new environment boots from the image. Unset renders no mode, which Substrate reads as enabled")

	return cmd
}

// buildManifests returns the Kubernetes objects that make up a deployment,
// in apply order.
func buildManifests(cfg manifestConfig) []any {
	pools := buildWorkerPools(cfg)
	objs := make([]any, 0, 4+len(pools))
	objs = append(objs, buildNamespace(cfg))
	for _, p := range pools {
		objs = append(objs, p)
	}
	objs = append(objs, buildAPIServiceAccount(cfg))
	if cfg.environmentMetadata {
		role, binding := buildEnvironmentStoreRole(cfg)
		objs = append(objs, role, binding)
	}
	if cfg.oidcDiscovery {
		objs = append(objs, buildIssuerDiscoveryBinding(cfg))
	}
	if cfg.defaultEgressPolicy != nil {
		objs = append(objs, buildDefaultEgressPolicyConfigMap(cfg))
	}
	if len(cfg.authzPolicy) > 0 {
		objs = append(objs, buildAuthzPolicyConfigMap(cfg))
	}
	if len(cfg.oidcConfig) > 0 {
		objs = append(objs, buildOIDCConfigMap(cfg))
	}
	objs = append(objs,
		buildAPIDeployment(cfg),
		buildAPIService(cfg),
	)
	if cfg.networkPolicy {
		objs = append(objs, buildNetworkPolicy(cfg))
	}
	if cfg.podMonitoring {
		objs = append(objs, buildPodMonitoring(apiName, cfg.namespace))
	}
	return objs
}

// The default egress policy of ate-env-api (EG-28): one ConfigMap with the
// operator's file under one key, mounted read-only into the pod.
const (
	defaultEgressPolicyConfigMap = apiName + "-default-egress-policy"
	defaultEgressPolicyKey       = "policy.json"
	defaultEgressPolicyMountPath = "/etc/ate-env/default-egress-policy"
	// defaultEgressPolicyHashAnnotation is on the pod template, with the
	// SHA-256 of the file: ate-env-api reads the file once at start, so a
	// changed file must replace the pods, and a changed annotation does.
	defaultEgressPolicyHashAnnotation = "ate-env.dev/default-egress-policy-sha256"
	// maxConfigMapBytes is the most the keys and values of one ConfigMap
	// hold together (Kubernetes' MaxSecretSize, which also bounds a
	// ConfigMap).
	maxConfigMapBytes = 1 << 20
)

// readDefaultEgressPolicy reads the file of --default-egress-policy-file and
// returns its content when ate-env-api would accept it and a ConfigMap can
// hold it (EG-28).
func readDefaultEgressPolicy(path string) ([]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("--default-egress-policy-file: %w", err)
	}
	if _, err := apiservice.ParseDefaultEgressPolicy(data); err != nil {
		return nil, fmt.Errorf("--default-egress-policy-file %s: %w", path, err)
	}
	if size := len(defaultEgressPolicyKey) + len(data); size > maxConfigMapBytes {
		return nil, fmt.Errorf("--default-egress-policy-file %s: %d bytes with key %q, and a ConfigMap holds at most %d (1 MiB); mount a larger file into ate-env-api another way and set its --default-egress-policy-file", path, size, defaultEgressPolicyKey, maxConfigMapBytes)
	}
	return data, nil
}

// buildDefaultEgressPolicyConfigMap returns the ConfigMap with the default
// egress policy, as the operator's file has it.
func buildDefaultEgressPolicyConfigMap(cfg manifestConfig) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: metav1.ObjectMeta{Name: defaultEgressPolicyConfigMap, Namespace: cfg.namespace, Labels: map[string]string{"app": apiName}},
		Data:       map[string]string{defaultEgressPolicyKey: string(cfg.defaultEgressPolicy)},
	}
}

// The authorization policy of ate-env-api (CA-18): one ConfigMap with the
// operator's file under one key, mounted read-only as a directory without
// subPath so the kubelet updates the file on ConfigMap change and ate-env-api
// reloads it without a pod restart.
const (
	authzPolicyConfigMap = apiName + "-authz-policy"
	authzPolicyKey       = "policy.yaml"
	authzPolicyMountPath = "/etc/ate-env/authz-policy"
)

// readAuthzPolicy reads the file of --api-authz-policy-file and returns its
// content and whether it binds anonymous when ate-env-api would accept it
// (CA-7) and a ConfigMap can hold it (CA-18).
func readAuthzPolicy(path string) ([]byte, bool, error) {
	data, err := readConfigMapFile("--api-authz-policy-file", "-authz-policy-file", path, authzPolicyKey)
	if err != nil {
		return nil, false, err
	}
	policy, err := apiservice.ParseAuthzPolicy(data)
	if err != nil {
		return nil, false, fmt.Errorf("--api-authz-policy-file %s: %w", path, err)
	}
	return data, policy.Names(apiservice.PrincipalAnonymous), nil
}

// readConfigMapFile reads the local file of flag for a ConfigMap key with a
// bounded read, and refuses one that with key exceeds what a ConfigMap holds
// or is not valid UTF-8. serverFlag names the ate-env-api flag that the
// errors suggest for a larger file.
func readConfigMapFile(flag, serverFlag, path, key string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", flag, err)
	}
	defer f.Close()
	tooLarge := func(fileSize int64) error {
		if fileSize > 0 {
			return fmt.Errorf("%s %s: %d bytes, exceeds %d bytes (1 MiB), the most a ConfigMap holds; mount a larger file into ate-env-api another way and set its %s", flag, path, fileSize, maxConfigMapBytes, serverFlag)
		}
		return fmt.Errorf("%s %s: exceeds %d bytes (1 MiB), the most a ConfigMap holds; mount a larger file into ate-env-api another way and set its %s", flag, path, maxConfigMapBytes, serverFlag)
	}
	if info, err := f.Stat(); err == nil && info.Mode().IsRegular() && info.Size() > maxConfigMapBytes {
		return nil, tooLarge(info.Size())
	}
	data, err := io.ReadAll(io.LimitReader(f, maxConfigMapBytes+1))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", flag, err)
	}
	if len(data) > maxConfigMapBytes {
		var fileSize int64
		if info, err := f.Stat(); err == nil && info.Mode().IsRegular() && info.Size() > maxConfigMapBytes {
			fileSize = info.Size()
		}
		return nil, tooLarge(fileSize)
	}
	if size := len(key) + len(data); size > maxConfigMapBytes {
		return nil, fmt.Errorf("%s %s: %d bytes with key %q, and a ConfigMap holds at most %d (1 MiB); mount a larger file into ate-env-api another way and set its %s", flag, path, size, key, maxConfigMapBytes, serverFlag)
	}
	if !utf8.Valid(data) {
		return nil, fmt.Errorf("%s %s: file is not valid UTF-8", flag, path)
	}
	return data, nil
}

// buildAuthzPolicyConfigMap returns the ConfigMap with the authorization
// policy, as the operator's file has it.
func buildAuthzPolicyConfigMap(cfg manifestConfig) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: metav1.ObjectMeta{Name: authzPolicyConfigMap, Namespace: cfg.namespace, Labels: map[string]string{"app": apiName}},
		Data:       map[string]string{authzPolicyKey: string(cfg.authzPolicy)},
	}
}

// The OIDC providers of ate-env-api (CA-17): one ConfigMap with the
// operator's file under one key, mounted read-only into the pod.
const (
	oidcConfigMap       = apiName + "-oidc-config"
	oidcConfigKey       = "oidc.yaml"
	oidcConfigMountPath = "/etc/ate-env/oidc"
	// oidcConfigHashAnnotation is on the pod template, with the SHA-256 of
	// the file: ate-env-api reads the file once at start, so a changed file
	// must replace the pods, and a changed annotation does.
	oidcConfigHashAnnotation = "ate-env.dev/oidc-config-sha256"
	// A provider whose discoveryTokenFile is oidcDiscoveryTokenFile reads
	// the discovery document and keys of the cluster's own issuer: the
	// manifest mounts a ServiceAccount token there and the namespace's
	// kube-root-ca.crt at oidcDiscoveryCAFile, and binds
	// issuerDiscoveryClusterRole, which grants the discovery URLs only.
	oidcDiscoveryDir           = "/var/run/secrets/ate-env-oidc"
	oidcDiscoveryTokenFile     = oidcDiscoveryDir + "/token"
	oidcDiscoveryCAFile        = oidcDiscoveryDir + "/ca.crt"
	issuerDiscoveryClusterRole = "system:service-account-issuer-discovery"
)

// issuerDiscoveryBindingName names the ClusterRoleBinding of
// issuerDiscoveryClusterRole. A ClusterRoleBinding has no namespace, so the
// name carries the deployment's.
func issuerDiscoveryBindingName(namespace string) string {
	return namespace + ":" + apiName + "-issuer-discovery"
}

// checkAPIAuthn checks --api-client-ca and --api-oidc-config-file against
// the flags they depend on (CA-17, CA-34). clientCASet and oidcSet report
// whether each was set on the command line.
func (c *manifestConfig) checkAPIAuthn(clientCASet, oidcSet bool) error {
	if clientCASet && c.apiClientCA != apiClientCAPodidentity {
		return fmt.Errorf("--api-client-ca %q: want %s", c.apiClientCA, apiClientCAPodidentity)
	}
	for _, f := range []struct {
		set              bool
		flag, serverFlag string
		caller           string
	}{
		{clientCASet, "--api-client-ca", "-tls-client-ca-file", "each client certificate"},
		{oidcSet, "--api-oidc-config-file", "-oidc-config-file", "each OIDC caller"},
	} {
		if !f.set {
			continue
		}
		if len(c.authzPolicy) == 0 {
			return fmt.Errorf("%s needs --api-authz-policy-file: without a policy, %s could use every atespace", f.flag, f.caller)
		}
		if c.insecureNoAuth {
			return fmt.Errorf("%s cannot be set with --insecure-no-auth: ate-env-api refuses -insecure-no-auth with %s at start", f.flag, f.serverFlag)
		}
	}
	if clientCASet && c.apiTLS == apiTLSOff {
		return errors.New("--api-client-ca needs --api-tls=podcert or --api-tls=secret: ate-env-api refuses -tls-client-ca-file without -tls-cert-file at start")
	}
	return nil
}

// readOIDCConfig reads the file of --api-oidc-config-file into c when
// ate-env-api would accept it at start (CA-27) and a ConfigMap can hold it.
// It fetches no discovery document (CA-17).
func (c *manifestConfig) readOIDCConfig(filePath string) error {
	if filePath == "" {
		return errors.New("--api-oidc-config-file is empty; omit it to deploy without OIDC")
	}
	data, err := readConfigMapFile("--api-oidc-config-file", "-oidc-config-file", filePath, oidcConfigKey)
	if err != nil {
		return err
	}
	cfg, err := apiservice.ParseOIDCConfig(data)
	if err != nil {
		return fmt.Errorf("--api-oidc-config-file %s: %w", filePath, err)
	}
	// A provider that names a file of the discovery directory must name
	// both, because the manifest mounts both or neither. Clean paths before
	// comparing so redundant slashes or dot segments match the canonical path.
	cleanPath := func(s string) string {
		if s == "" {
			return ""
		}
		return path.Clean(s)
	}
	c.oidcDiscovery = false
	c.oidcExternal = false
	for _, p := range cfg.ProviderFiles() {
		tok, ca := cleanPath(p.DiscoveryTokenFile), cleanPath(p.CertificateAuthorityFile)
		if tok == oidcDiscoveryTokenFile && ca == oidcDiscoveryCAFile {
			c.oidcDiscovery = true
			continue
		}
		for _, f := range []string{tok, ca} {
			if f == oidcDiscoveryDir || strings.HasPrefix(f, oidcDiscoveryDir+"/") {
				return fmt.Errorf("--api-oidc-config-file %s: provider %q names %s; a provider that uses %s must set discoveryTokenFile %s and certificateAuthorityFile %s", filePath, p.Name, f, oidcDiscoveryDir, oidcDiscoveryTokenFile, oidcDiscoveryCAFile)
			}
		}
		c.oidcExternal = true
	}
	c.oidcConfig = data
	return nil
}

// buildOIDCConfigMap returns the ConfigMap with the OIDC providers, as the
// operator's file has them.
func buildOIDCConfigMap(cfg manifestConfig) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: metav1.ObjectMeta{Name: oidcConfigMap, Namespace: cfg.namespace, Labels: map[string]string{"app": apiName}},
		Data:       map[string]string{oidcConfigKey: string(cfg.oidcConfig)},
	}
}

// buildIssuerDiscoveryBinding returns the ClusterRoleBinding that lets
// ate-env-api's ServiceAccount read the cluster's OIDC discovery document
// and keys, which the API server serves only to callers with that role.
func buildIssuerDiscoveryBinding(cfg manifestConfig) *rbacv1.ClusterRoleBinding {
	return &rbacv1.ClusterRoleBinding{
		TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "ClusterRoleBinding"},
		ObjectMeta: metav1.ObjectMeta{Name: issuerDiscoveryBindingName(cfg.namespace), Labels: map[string]string{"app": apiName}},
		RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: issuerDiscoveryClusterRole},
		Subjects:   []rbacv1.Subject{{Kind: "ServiceAccount", Name: apiName, Namespace: cfg.namespace}},
	}
}

// environmentStoreRoleName names the Role and the RoleBinding of ate-env-api's
// environment store.
const environmentStoreRoleName = apiName + "-environment-store"

// buildEnvironmentStoreRole returns what ate-env-api's environment store
// needs from Kubernetes (internal/envstore): a Role on the ConfigMaps of the
// namespace, and its binding to ate-env-api's ServiceAccount. The store keeps
// one ConfigMap for each environment that has a label or a deadline, with a
// name it derives from the environment, thus the Role cannot name them:
// Kubernetes RBAC restricts create, list and watch by kind, not by name.
func buildEnvironmentStoreRole(cfg manifestConfig) (*rbacv1.Role, *rbacv1.RoleBinding) {
	meta := metav1.ObjectMeta{
		Name:      environmentStoreRoleName,
		Namespace: cfg.namespace,
		Labels:    map[string]string{"app": apiName},
	}
	role := &rbacv1.Role{
		TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "Role"},
		ObjectMeta: meta,
		Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{""},
			Resources: []string{"configmaps"},
			// The calls internal/envstore makes (envstore.Verbs), and no
			// other: it reads from its informer and from a list of one name,
			// thus it never gets an object.
			Verbs: []string{"list", "watch", "create", "update", "delete"},
		}},
	}
	binding := &rbacv1.RoleBinding{
		TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "RoleBinding"},
		ObjectMeta: meta,
		RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "Role", Name: environmentStoreRoleName},
		Subjects:   []rbacv1.Subject{{Kind: "ServiceAccount", Name: apiName, Namespace: cfg.namespace}},
	}
	return role, binding
}

// buildPodMonitoring returns the PodMonitoring named app in namespace that
// scrapes the metrics port of the pods labeled app=<app>: ate-env-api's or
// ate-env-reporter's. Managed Service for Prometheus adds the project,
// location, cluster and namespace labels to each series. This repository
// links no Go type for the kind, so the object is a map.
func buildPodMonitoring(app, namespace string) map[string]any {
	return map[string]any{
		"apiVersion": "monitoring.googleapis.com/v1",
		"kind":       "PodMonitoring",
		"metadata": map[string]any{
			"name":      app,
			"namespace": namespace,
			"labels":    map[string]any{"app": app},
		},
		"spec": map[string]any{
			"selector": map[string]any{"matchLabels": map[string]any{"app": app}},
			"endpoints": []any{map[string]any{
				"port":     metricsPortName,
				"path":     "/metrics",
				"interval": podMonitoringInterval,
			}},
		},
	}
}

// apiPrincipal is the identity ate-env-api presents to the Substrate control
// plane: its own ServiceAccount, through a projected token. Access policies
// name it with a "user:" prefix (see the access-policy subcommand).
func apiPrincipal(namespace string) string {
	return "system:serviceaccount:" + namespace + ":" + apiName
}

// buildAPIServiceAccount returns the ServiceAccount ate-env-api runs as. A
// dedicated account gives the control plane a stable principal to authorize;
// the namespace's default account would be shared with anything else there.
// The account automounts no API token: the Deployment mounts one for the
// environment store and for OIDC discovery.
func buildAPIServiceAccount(cfg manifestConfig) *corev1.ServiceAccount {
	automount := false
	return &corev1.ServiceAccount{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ServiceAccount"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      apiName,
			Namespace: cfg.namespace,
			Labels:    map[string]string{"app": apiName},
		},
		AutomountServiceAccountToken: &automount,
	}
}

// buildAccessPolicy returns the Substrate access policy that lets ate-env-api
// manage environments in one atespace: the editor role creates, suspends and
// deletes actors, and creates the per-image templates it derives.
func buildAccessPolicy(namespace string) *ateapipb.AccessPolicy {
	return &ateapipb.AccessPolicy{
		Metadata: &ateapipb.ResourceMetadata{Name: "default"},
		Bindings: []*ateapipb.Binding{{
			Role:    "editor",
			Members: []string{"user:" + apiPrincipal(namespace)},
		}},
	}
}

// buildGlobalAccessPolicy returns the global Substrate access policy binding
// that lets ate-env-api list workers (ListPlacementDomains, and WarmImage
// with nodes 0): the viewer role at the global scope, whose policy has no
// atespace.
func buildGlobalAccessPolicy(namespace string) *ateapipb.AccessPolicy {
	return &ateapipb.AccessPolicy{
		Metadata: &ateapipb.ResourceMetadata{Name: "default"},
		Bindings: []*ateapipb.Binding{{
			Role:    "viewer",
			Members: []string{"user:" + apiPrincipal(namespace)},
		}},
	}
}

// writeActorTemplate writes a single Substrate ActorTemplate as protojson-shaped YAML.
func writeActorTemplate(w io.Writer, tmpl *ateapipb.ActorTemplate) error {
	return writeProtoYAML(w, tmpl, "actor template")
}

// writeProtoYAML writes a Substrate control-plane message as protojson-shaped
// YAML, the form kubectl-ate reads, without its server-managed status.
func writeProtoYAML(w io.Writer, msg proto.Message, what string) error {
	opts := protojson.MarshalOptions{
		UseProtoNames: false,
	}
	jsonBytes, err := opts.Marshal(msg)
	if err != nil {
		return fmt.Errorf("encoding %s json: %w", what, err)
	}
	var m map[string]any
	if err := json.Unmarshal(jsonBytes, &m); err != nil {
		return fmt.Errorf("decoding %s json: %w", what, err)
	}
	delete(m, "status")
	prune(m)
	data, err := yaml.Marshal(m)
	if err != nil {
		return fmt.Errorf("encoding %s yaml: %w", what, err)
	}
	_, err = w.Write(data)
	return err
}

// writeManifests writes the objects as a multi-document YAML stream.
func writeManifests(w io.Writer, objs []any) error {
	for i, obj := range objs {
		var jsonBytes []byte
		var err error
		if m, ok := obj.(proto.Message); ok {
			jsonBytes, err = protojson.Marshal(m)
		} else {
			jsonBytes, err = json.Marshal(obj)
		}
		if err != nil {
			return fmt.Errorf("encoding json: %w", err)
		}
		var m map[string]any
		if err := json.Unmarshal(jsonBytes, &m); err != nil {
			return fmt.Errorf("decoding json: %w", err)
		}
		delete(m, "status")
		prune(m)
		data, err := yaml.Marshal(m)
		if err != nil {
			return fmt.Errorf("encoding manifest: %w", err)
		}
		if i > 0 {
			if _, err := io.WriteString(w, "---\n"); err != nil {
				return err
			}
		}
		if _, err := w.Write(data); err != nil {
			return err
		}
	}
	return nil
}

func prune(v any) any {
	switch val := v.(type) {
	case map[string]any:
		for k, child := range val {
			cleaned := prune(child)
			if cleaned == nil {
				delete(val, k)
				continue
			}
			if m, ok := cleaned.(map[string]any); ok && len(m) == 0 {
				delete(val, k)
				continue
			}
			val[k] = cleaned
		}
		if len(val) == 0 {
			return nil
		}
		return val
	case []any:
		for i, elem := range val {
			val[i] = prune(elem)
		}
		return val
	default:
		return val
	}
}

// apiAccessLabel is the namespace label Substrate's network policy requires of
// in-cluster API clients: ate-system denies ingress by default and admits
// non-worker pods from namespaces carrying it (substrate #2522). Without it
// ate-env-api cannot reach ateapi and crash-loops on its startup atespace check.
const apiAccessLabel = "ate.dev/api-access"

func buildNamespace(cfg manifestConfig) *corev1.Namespace {
	return &corev1.Namespace{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
		ObjectMeta: metav1.ObjectMeta{
			Name:   cfg.namespace,
			Labels: map[string]string{apiAccessLabel: "true"},
		},
	}
}

func buildWorkerPool(cfg manifestConfig) *atev1.WorkerPool {
	return buildWorkerPools(cfg)[0]
}

// buildWorkerPools returns one shared WorkerPool when cfg.domains is 0, or
// cfg.domains placement-domain WorkerPools (<workerPool>-d<offset> ..
// <workerPool>-d<offset+domains-1>) that share workerPoolLabel and carry
// domainLabel in both metadata.labels and spec.template.nodeSelector.
func buildWorkerPools(cfg manifestConfig) []*atev1.WorkerPool {
	if cfg.domains == 0 {
		var podTmpl *atev1.WorkerPoolPodTemplate
		if len(cfg.nodeSelector) > 0 {
			podTmpl = &atev1.WorkerPoolPodTemplate{
				NodeSelector: maps.Clone(cfg.nodeSelector),
			}
		}
		return []*atev1.WorkerPool{newWorkerPoolObject(
			cfg.namespace,
			cfg.workerPool,
			map[string]string{workerPoolLabel: cfg.workerPool},
			cfg.replicas,
			cfg.workerImage,
			podTmpl,
		)}
	}

	pools := make([]*atev1.WorkerPool, cfg.domains)
	for i := range cfg.domains {
		idx := cfg.domainOffset + i
		dom := fmt.Sprintf("d%d", idx)
		nodeSel := make(map[string]string, len(cfg.nodeSelector)+1)
		maps.Copy(nodeSel, cfg.nodeSelector)
		nodeSel[domainLabel] = dom
		pools[i] = newWorkerPoolObject(
			cfg.namespace,
			domainPoolName(cfg.workerPool, idx),
			map[string]string{
				workerPoolLabel: cfg.workerPool,
				domainLabel:     dom,
			},
			cfg.replicas,
			cfg.workerImage,
			&atev1.WorkerPoolPodTemplate{NodeSelector: nodeSel},
		)
	}
	return pools
}

func newWorkerPoolObject(namespace, name string, labels map[string]string, replicas int32, workerImage string, podTmpl *atev1.WorkerPoolPodTemplate) *atev1.WorkerPool {
	return &atev1.WorkerPool{
		TypeMeta: metav1.TypeMeta{
			APIVersion: atev1.GroupVersion.String(),
			Kind:       "WorkerPool",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			// Copied to the pool's workers; templates select the pool by
			// workerPoolLabel, and CreateEnvironment.worker_selector narrows
			// to a domain by domainLabel.
			Labels: labels,
		},
		Spec: atev1.WorkerPoolSpec{
			Replicas:    replicas,
			WorkerImage: workerImage,
			Template:    podTmpl,
			// The CRD requires exactly one sandbox class per pool. Since
			// substrate#2780 the pool alone decides the sandbox: the
			// ActorTemplate names none, and an actor restores onto a worker of
			// its snapshot's class. The configRef is the SandboxConfig the
			// workers run.
			SandboxClasses: []atev1.WorkerPoolSandboxClass{{
				Name:      atev1.SandboxClassGvisor,
				ConfigRef: &atev1.SandboxConfigReference{Name: sandboxConfigName},
			}},
		},
	}
}

func buildActorTemplate(cfg templateConfig) *ateapipb.ActorTemplate {
	atespace := cfg.atespace
	if atespace == "" {
		atespace = apiservice.DefaultAtespace
	}
	pool := cfg.workerPool
	if pool == "" {
		pool = defaultTemplatePool
	}
	return &ateapipb.ActorTemplate{
		Metadata: &ateapipb.ResourceMetadata{
			Name:     cfg.template,
			Atespace: atespace,
		},
		// Pin the actors to their pool, thus to its sandbox class: the
		// template names no class since substrate#2780.
		WorkerSelector: &ateapipb.Selector{MatchLabels: map[string]string{workerPoolLabel: pool}},
		Containers: []*ateapipb.Container{{
			Name:    "guest",
			Image:   cfg.guestImage,
			Command: cfg.guestCommand,
			Env: []*ateapipb.EnvVar{{
				Name:  "PORT",
				Value: "80",
			}},
			WakeupProbe: &ateapipb.WakeupProbe{
				HttpGet: &ateapipb.HttpGetAction{
					Path: "/readyz",
					Port: 80,
				},
				TimeoutSeconds: cfg.wakeupTimeoutSeconds(),
			},
		}},
		SnapshotConfig: cfg.snapshotConfig(),
		Resources:      resourceLimits(orDefault(cfg.cpu, defaultActorCPU), orDefault(cfg.memory, defaultActorMemory)),
	}
}

// resourceLimits renders the cpu and memory quantities as the integer limits
// Substrate carries since v0.6.0: millicores and bytes, rounded up, so a
// fraction of either becomes one. The flags were checked by
// validateResources, and the defaults are constants, so the parse cannot
// fail here.
func resourceLimits(cpu, memory string) *ateapipb.ResourceRequirements {
	c, m := resource.MustParse(cpu), resource.MustParse(memory)
	return &ateapipb.ResourceRequirements{Limits: &ateapipb.Resources{
		CpuMillicores: c.MilliValue(),
		MemoryBytes:   m.Value(),
	}}
}

func orDefault(v, def string) string {
	if v == "" {
		return def
	}
	return v
}

// buildTemplate returns the ActorTemplate for cfg: the guest template from
// buildActorTemplate with the workspace flag applied and, when a rootfs image is
// set, that image as the container with the guest mounted into it.
func buildTemplate(cfg templateConfig) (*ateapipb.ActorTemplate, error) {
	// snapshotConfig reads an unknown fidelity as memory, so check here too
	// for a caller that did not run the command's own checks.
	if err := cfg.validateSnapshot(); err != nil {
		return nil, err
	}
	tmpl := buildActorTemplate(cfg)
	c := tmpl.Containers[0]
	env, err := cfg.containerEnv()
	if err != nil {
		return nil, err
	}
	c.Env = append(c.Env, env...)
	// Set before any rootfs-image derivation, like the layers below, thus a
	// derived template keeps the capabilities. A repeated name goes in once,
	// at its first position.
	if len(cfg.addCapabilities) > 0 {
		var add []string
		for _, name := range cfg.addCapabilities {
			if !slices.Contains(add, name) {
				add = append(add, name)
			}
		}
		c.SecurityContext = &ateapipb.SecurityContext{
			Capabilities: &ateapipb.Capabilities{Add: add},
		}
	}
	command := append([]string(nil), c.Command...)
	if cfg.workspace != "" {
		command = append(command, "-workspace", cfg.workspace)
	}
	// Extra runtimes: each layer is an image volume, each sidecar a flag the
	// guest acts on. They are added before any rootfs-image derivation so the
	// derived template inherits them, and so do environments created from
	// it with an image of their own.
	layers, err := parseLayers(cfg.layers)
	if err != nil {
		return nil, err
	}
	for _, l := range layers {
		tmpl.Volumes = append(tmpl.Volumes, &ateapipb.Volume{
			Name:  l.name,
			Image: &ateapipb.ImageVolumeSource{Reference: l.image},
		})
		c.VolumeMounts = append(c.VolumeMounts, &ateapipb.VolumeMount{Name: l.name, MountPath: l.mountPath})
	}
	for _, s := range cfg.sidecars {
		command = append(command, "-sidecar", s)
	}
	for _, u := range cfg.sidecarReadyz {
		command = append(command, "-sidecar-readyz", u)
	}
	// An older guest does not know the sidecar-only prefix and would start
	// the sidecars without those values. This flag makes it exit instead.
	if len(cfg.sidecarEnv) > 0 {
		command = append(command, "-"+sidecarenv.RequiredFlag)
	}
	c.Command = command
	if cfg.rootfsImage == "" {
		return tmpl, nil
	}
	return apiservice.DeriveImageTemplate(tmpl, cfg.template, cfg.rootfsImage)
}

// buildAPIDeployment returns the ate-env-api Deployment, pointed at the
// in-cluster Substrate endpoints.
func buildAPIDeployment(cfg manifestConfig) *appsv1.Deployment {
	// The pod has no Kubernetes API token unless the environment store is
	// on. The discovery token of --api-oidc-config-file is a second
	// projected token of the ServiceAccount, valid for the Kubernetes API
	// with all the account's permissions.
	automountAPIToken := cfg.environmentMetadata
	labels := map[string]string{"app": apiName}
	replicas := cfg.apiReplicas
	tokenExpiration := int64(7200)
	args := []string{
		"-listen", fmt.Sprintf("0.0.0.0:%d", cfg.apiPort),
		"-ateapi-token-file=/var/run/secrets/ateapi/token",
		// ate-env-api allows the Service's in-cluster names itself: it reads
		// the namespace and the cluster domain from the pod's resolv.conf,
		// else the namespace from POD_NAMESPACE below.
		"-service-name=" + apiName,
	}
	if len(cfg.allowedHosts) > 0 {
		args = append(args, "-allowed-hosts="+strings.Join(cfg.allowedHosts, ","))
	}
	mounts := []corev1.VolumeMount{{
		Name:      "ateapi-token",
		MountPath: "/var/run/secrets/ateapi",
		ReadOnly:  true,
	}}
	volumes := []corev1.Volume{{
		Name: "ateapi-token",
		VolumeSource: corev1.VolumeSource{
			Projected: &corev1.ProjectedVolumeSource{
				Sources: []corev1.VolumeProjection{{
					ServiceAccountToken: &corev1.ServiceAccountTokenProjection{
						Audience:          "api.ate-system.svc",
						ExpirationSeconds: &tokenExpiration,
						Path:              "token",
					},
				}},
			},
		},
	}}
	if cfg.routerTLS {
		// The router's TLS listeners need the pod's identity certificate and
		// the CA of the router's own certificate; both are projected by the
		// kubelet and rotated in place (see internal/routertls).
		args = append(args,
			"-atenet-client-cert="+routerCredentialBundlePath,
			"-atenet-ca-file="+routerTrustBundlePath,
			// The servicedns bundle also signs ate-api-server's serving
			// certificate, so the control plane connection is verified
			// with it instead of skipping verification.
			"-ateapi-ca-file="+routerTrustBundlePath)
		trustMount, trustVolume := servicednsTrustBundle()
		mounts = append(mounts,
			corev1.VolumeMount{Name: "podidentity", MountPath: "/run/podidentity.podcert.ate.dev", ReadOnly: true},
			trustMount)
		volumes = append(volumes,
			corev1.Volume{Name: "podidentity", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
				Sources: []corev1.VolumeProjection{{PodCertificate: &corev1.PodCertificateProjection{
					SignerName:           podidentitySigner,
					KeyType:              "ECDSAP256",
					CredentialBundlePath: "credential-bundle.pem",
				}}},
			}}},
			trustVolume)
	}
	probeScheme := corev1.URISchemeHTTPS
	switch cfg.apiTLS {
	case apiTLSPodcert:
		// The servicedns signer issues a certificate for the Service that
		// selects the pod, and the kubelet rotates it in place.
		args = append(args,
			"-tls-cert-file="+apiTLSCredentialBundlePath,
			"-tls-key-file="+apiTLSCredentialBundlePath)
		mounts = append(mounts, corev1.VolumeMount{Name: "servicedns-cert", MountPath: path.Dir(apiTLSCredentialBundlePath), ReadOnly: true})
		volumes = append(volumes, corev1.Volume{Name: "servicedns-cert", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
			Sources: []corev1.VolumeProjection{{PodCertificate: &corev1.PodCertificateProjection{
				SignerName:           "servicedns.podcert.ate.dev/identity",
				KeyType:              "ECDSAP256",
				CredentialBundlePath: path.Base(apiTLSCredentialBundlePath),
			}}},
		}}})
	case apiTLSSecret:
		args = append(args,
			"-tls-cert-file="+apiTLSSecretMountPath+"/"+corev1.TLSCertKey,
			"-tls-key-file="+apiTLSSecretMountPath+"/"+corev1.TLSPrivateKeyKey)
		mounts = append(mounts, corev1.VolumeMount{Name: "ate-env-tls", MountPath: apiTLSSecretMountPath, ReadOnly: true})
		volumes = append(volumes, corev1.Volume{Name: "ate-env-tls", VolumeSource: corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{SecretName: cfg.apiTLSSecret},
		}})
	default:
		args = append(args, "-insecure-plaintext")
		probeScheme = corev1.URISchemeHTTP
	}
	if cfg.apiClientCA == apiClientCAPodidentity {
		// The podidentity bundle signs the pod identity certificates of
		// caller pods, and the kubelet rewrites it on rotation, which
		// ate-env-api picks up at the next handshake.
		args = append(args, "-tls-client-ca-file="+apiClientCATrustBundlePath)
		m, v := clusterTrustBundle(podidentitySigner, apiClientCATrustBundlePath)
		mounts = append(mounts, m)
		volumes = append(volumes, v)
	}
	if cfg.insecureNoAuth {
		args = append(args, "-insecure-no-auth")
	}
	if cfg.authTokenSecret != "" {
		args = append(args, "-auth-token-file="+authTokenMountPath+"/"+authTokenSecretKey)
		mounts = append(mounts, corev1.VolumeMount{
			Name:      "ate-env-auth",
			MountPath: authTokenMountPath,
			ReadOnly:  true,
		})
		volumes = append(volumes, corev1.Volume{
			Name: "ate-env-auth",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName: cfg.authTokenSecret,
				},
			},
		})
	}
	if cfg.authTokensSecret != "" {
		args = append(args, "-auth-tokens-file="+authTokensMountPath+"/"+authTokensSecretKey)
		mounts = append(mounts, corev1.VolumeMount{
			Name:      "ate-env-auth-tokens",
			MountPath: authTokensMountPath,
			ReadOnly:  true,
		})
		volumes = append(volumes, corev1.Volume{
			Name: "ate-env-auth-tokens",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName: cfg.authTokensSecret,
					Items:      []corev1.KeyToPath{{Key: authTokensSecretKey, Path: authTokensSecretKey}},
				},
			},
		})
	}
	if cfg.portCapabilitySecret != "" {
		args = append(args, "-port-capability-key-file="+portCapabilityMountPath+"/"+portCapabilitySecretKey)
		mounts = append(mounts, corev1.VolumeMount{
			Name:      "ate-env-port-capability",
			MountPath: portCapabilityMountPath,
			ReadOnly:  true,
		})
		volumes = append(volumes, corev1.Volume{
			Name: "ate-env-port-capability",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName: cfg.portCapabilitySecret,
					Items:      []corev1.KeyToPath{{Key: portCapabilitySecretKey, Path: portCapabilitySecretKey}},
				},
			},
		})
	}
	if a := strings.TrimSpace(cfg.portProxyAtespaces); a != "" {
		args = append(args, "-port-proxy-atespaces="+a)
	}
	if s := strings.TrimSpace(cfg.portProxyHostSuffix); s != "" {
		args = append(args, "-port-proxy-host-suffix="+s)
	}
	if a := strings.TrimSpace(cfg.listAtespaces); a != "" {
		args = append(args, "-list-environments-atespaces="+a)
	}
	if cfg.environmentMetadata {
		args = append(args, "-environment-store=configmaps")
	}
	if cfg.egressPolicyCacheTTLSet {
		args = append(args, "-egress-policy-cache-ttl="+cfg.egressPolicyCacheTTL.String())
	}
	if cfg.routerPoolSizeSet {
		args = append(args, fmt.Sprintf("-router-pool-size=%d", cfg.routerPoolSize))
	}
	if cfg.reactiveWakeSet {
		args = append(args, fmt.Sprintf("-reactive-wake=%t", cfg.reactiveWake))
	}
	if cfg.wakeNoCapacityGrace > 0 {
		args = append(args, "-wake-no-capacity-grace="+cfg.wakeNoCapacityGrace.String())
	}
	if cfg.derivedTemplatesPerAtespace > 0 {
		// Double dash matches TG-7; Go's flag package accepts both forms.
		args = append(args, fmt.Sprintf("--derived-templates-per-atespace=%d", cfg.derivedTemplatesPerAtespace))
	}
	if cfg.maxSnapshotsPerAtespace > 0 {
		args = append(args, fmt.Sprintf("-max-snapshots-per-atespace=%d", cfg.maxSnapshotsPerAtespace))
	}
	if cfg.templateGCIdle > 0 {
		// Double dash matches TG-38 and the Flags table in template-gc.md;
		// Go's flag package accepts both forms.
		args = append(args, "--template-gc-idle="+cfg.templateGCIdle.String())
		if cfg.templateGCFailedIdleSet {
			args = append(args, "--template-gc-failed-idle="+cfg.templateGCFailedIdle.String())
		}
		if cfg.templateGCDryRun {
			args = append(args, "--template-gc-dry-run")
		}
	}
	ports := []corev1.ContainerPort{{ContainerPort: cfg.apiPort}}
	var podAnnotations map[string]string
	if cfg.enableTracing {
		args = append(args, "-enable-tracing")
	}
	if cfg.metricsPort != 0 {
		args = append(args, fmt.Sprintf("-metrics-listen-addr=:%d", cfg.metricsPort))
		ports = append(ports, corev1.ContainerPort{Name: metricsPortName, ContainerPort: cfg.metricsPort})
		podAnnotations = map[string]string{
			"prometheus.io/scrape": "true",
			"prometheus.io/port":   fmt.Sprint(cfg.metricsPort),
			"prometheus.io/path":   "/metrics",
		}
	}
	if cfg.defaultEgressPolicy != nil {
		args = append(args, "-default-egress-policy-file="+defaultEgressPolicyMountPath+"/"+defaultEgressPolicyKey)
		mounts = append(mounts, corev1.VolumeMount{
			Name:      "default-egress-policy",
			MountPath: defaultEgressPolicyMountPath,
			ReadOnly:  true,
		})
		volumes = append(volumes, corev1.Volume{
			Name: "default-egress-policy",
			VolumeSource: corev1.VolumeSource{
				ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: defaultEgressPolicyConfigMap},
				},
			},
		})
		if podAnnotations == nil {
			podAnnotations = map[string]string{}
		}
		podAnnotations[defaultEgressPolicyHashAnnotation] = fmt.Sprintf("%x", sha256.Sum256(cfg.defaultEgressPolicy))
	}
	if len(cfg.authzPolicy) > 0 {
		args = append(args, "-authz-policy-file="+authzPolicyMountPath+"/"+authzPolicyKey)
		mounts = append(mounts, corev1.VolumeMount{
			Name:      "authz-policy",
			MountPath: authzPolicyMountPath,
			ReadOnly:  true,
		})
		volumes = append(volumes, corev1.Volume{
			Name: "authz-policy",
			VolumeSource: corev1.VolumeSource{
				ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: authzPolicyConfigMap},
				},
			},
		})
	}
	if len(cfg.oidcConfig) > 0 {
		args = append(args, "-oidc-config-file="+oidcConfigMountPath+"/"+oidcConfigKey)
		mounts = append(mounts, corev1.VolumeMount{Name: "oidc-config", MountPath: oidcConfigMountPath, ReadOnly: true})
		volumes = append(volumes, corev1.Volume{
			Name: "oidc-config",
			VolumeSource: corev1.VolumeSource{
				ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: oidcConfigMap},
				},
			},
		})
		if podAnnotations == nil {
			podAnnotations = map[string]string{}
		}
		podAnnotations[oidcConfigHashAnnotation] = fmt.Sprintf("%x", sha256.Sum256(cfg.oidcConfig))
	}
	if cfg.oidcDiscovery {
		// The token has the API server's default audience, which its
		// discovery URLs accept, and the shortest lifetime Kubernetes
		// allows, because it is a full API credential. ate-env-api reads
		// both files again for each discovery and JWKS request, so the
		// kubelet's rotation of the token reaches it.
		discoveryTokenExpiration := int64(600)
		mounts = append(mounts, corev1.VolumeMount{Name: "ate-env-oidc", MountPath: oidcDiscoveryDir, ReadOnly: true})
		volumes = append(volumes, corev1.Volume{Name: "ate-env-oidc", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
			Sources: []corev1.VolumeProjection{
				{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{ExpirationSeconds: &discoveryTokenExpiration, Path: path.Base(oidcDiscoveryTokenFile)}},
				{ConfigMap: &corev1.ConfigMapProjection{
					LocalObjectReference: corev1.LocalObjectReference{Name: "kube-root-ca.crt"},
					Items:                []corev1.KeyToPath{{Key: "ca.crt", Path: path.Base(oidcDiscoveryCAFile)}},
				}},
			},
		}}})
	}
	// POD_NAMESPACE lets ate-env-api name its own Service for the Host
	// check when /etc/resolv.conf has no search list.
	env := []corev1.EnvVar{{
		Name: "POD_NAMESPACE",
		ValueFrom: &corev1.EnvVarSource{
			FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.namespace"},
		},
	}}
	if cfg.otlpEndpoint != "" {
		env = append(env, corev1.EnvVar{Name: "OTEL_EXPORTER_OTLP_ENDPOINT", Value: cfg.otlpEndpoint})
	}
	if cfg.otlpInsecure {
		env = append(env, corev1.EnvVar{Name: "OTEL_EXPORTER_OTLP_INSECURE", Value: "true"})
	}
	podSecurity, containerSecurity := restrictedSecurityContext()
	return &appsv1.Deployment{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      apiName,
			Namespace: cfg.namespace,
			Labels:    labels,
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels, Annotations: podAnnotations},
				Spec: corev1.PodSpec{
					// The ServiceAccount is the principal the control plane
					// authorizes (buildAccessPolicy); the projected ateapi token
					// below is minted for it.
					ServiceAccountName:           apiName,
					AutomountServiceAccountToken: &automountAPIToken,
					SecurityContext:              podSecurity,
					Containers: []corev1.Container{{
						Name:            apiName,
						Image:           cfg.apiImage,
						SecurityContext: containerSecurity,
						// ateapi/atenet default to the in-cluster
						// Substrate service addresses.
						Args:         args,
						Env:          env,
						Ports:        ports,
						VolumeMounts: mounts,
						ReadinessProbe: &corev1.Probe{
							ProbeHandler: corev1.ProbeHandler{
								HTTPGet: &corev1.HTTPGetAction{
									Path:   "/healthz",
									Port:   intstr.FromInt32(cfg.apiPort),
									Scheme: probeScheme,
								},
							},
						},
					}},
					Volumes: volumes,
				},
			},
		},
	}
}

func buildAPIService(cfg manifestConfig) *corev1.Service {
	labels := map[string]string{"app": apiName}
	ports := []corev1.ServicePort{{
		Port:       cfg.apiPort,
		TargetPort: intstr.FromInt32(cfg.apiPort),
	}}
	if cfg.metricsPort != 0 {
		// A Service with several ports must name each.
		ports[0].Name = "api"
		ports = append(ports, corev1.ServicePort{
			Name:       metricsPortName,
			Port:       cfg.metricsPort,
			TargetPort: intstr.FromString(metricsPortName),
		})
	}
	return &corev1.Service{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Service"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      apiName,
			Namespace: cfg.namespace,
			Labels:    labels,
		},
		Spec: corev1.ServiceSpec{
			Selector: labels,
			Ports:    ports,
		},
	}
}

// envName is a POSIX environment variable name.
var envName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// parseEnv turns the NAME=VALUE values of flagName into env vars. PORT is the
// guest's own and cannot be overridden; a name given twice is an error. With
// secret, a malformed value is named by its position, not by its text, because
// the value can be the secret itself.
func parseEnv(flagName string, secret bool, flags []string) ([]*ateapipb.EnvVar, error) {
	var out []*ateapipb.EnvVar
	seen := map[string]bool{}
	for i, f := range flags {
		name, value, ok := strings.Cut(f, "=")
		if !ok || !envName.MatchString(name) {
			if secret {
				return nil, fmt.Errorf("%s value %d: want NAME=VALUE with NAME of letters, digits and '_', not starting with a digit", flagName, i+1)
			}
			return nil, fmt.Errorf("%s %q: want NAME=VALUE with NAME of letters, digits and '_', not starting with a digit", flagName, f)
		}
		if name == "PORT" {
			return nil, fmt.Errorf("%s PORT: PORT is the guest's listen port and is set by the template", flagName)
		}
		if seen[name] {
			return nil, fmt.Errorf("%s %s is given twice", flagName, name)
		}
		seen[name] = true
		out = append(out, &ateapipb.EnvVar{Name: name, Value: value})
	}
	return out, nil
}
