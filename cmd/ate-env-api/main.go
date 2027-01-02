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
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gke-labs/env-rl/internal/apiservice"
	"github.com/gke-labs/env-rl/internal/ate"
	"github.com/gke-labs/env-rl/internal/envstore"
	"github.com/gke-labs/env-rl/internal/hostcheck"
	"github.com/gke-labs/env-rl/internal/mcp"
	"github.com/gke-labs/env-rl/internal/portproxy"
	"github.com/gke-labs/env-rl/internal/routertls"
	"github.com/gke-labs/env-rl/internal/snapstore"
	"github.com/gke-labs/env-rl/internal/telemetry"
	"github.com/gke-labs/env-rl/internal/unknownfields"
	ateenvv1alpha "github.com/gke-labs/env-rl/proto/ateenv/v1alpha"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
)

// isLoopbackAddr reports whether addr is a loopback address, the exemption
// of CA-3 and CA-4. It accepts the name "localhost" without resolving it:
// the listener then binds to what the host resolver and /etc/hosts give for
// that name, which is a loopback address on a standard host.
func isLoopbackAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func splitCSV(s string) []string {
	var out []string
	for v := range strings.SplitSeq(s, ",") {
		if v = strings.TrimSpace(v); v != "" {
			out = append(out, v)
		}
	}
	return out
}

// listEnvironmentsAtespacesDefault is the default of
// -list-environments-atespaces: the default atespace alone, thus a server
// started without the flag lists no other atespace.
const listEnvironmentsAtespacesDefault = ate.DefaultAtespace

// atespacesFlag parses the value of the flag name, a list of atespaces
// (-port-proxy-atespaces, -list-environments-atespaces); "*" allows any
// atespace, and empty or a non-DNS-label entry is an error.
func atespacesFlag(name, v string) ([]string, error) {
	if strings.TrimSpace(v) == "*" {
		return nil, nil
	}
	out := splitCSV(v)
	if len(out) == 0 {
		return nil, fmt.Errorf("-%s is empty; name the atespaces, or * for any", name)
	}
	if slices.Contains(out, "*") {
		return nil, fmt.Errorf("-%s cannot combine * with other names", name)
	}
	for _, a := range out {
		if !portproxy.IsDNSLabel(a) {
			return nil, fmt.Errorf("-%s: atespace %q is not a valid DNS label (lowercase alphanumerics and '-', at most 63)", name, a)
		}
	}
	return out, nil
}

// Files that tell a pod its namespace and cluster domain.
const (
	resolvConfPath   = "/etc/resolv.conf"
	podNamespacePath = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
)

// serviceHostNames returns the in-cluster names of the Service service: the
// namespace and cluster domain come from the resolv.conf search list, which
// kubelet writes for each pod; else the namespace comes from POD_NAMESPACE or
// the ServiceAccount namespace file, without the cluster-domain name. An
// upgrade that keeps the old Deployment arguments thus keeps these names.
func serviceHostNames(service string, readFile func(string) ([]byte, error), getenv func(string) string) []string {
	if service == "" {
		return nil
	}
	var namespace, domain string
	if b, err := readFile(resolvConfPath); err == nil {
		namespace, domain = hostcheck.ClusterDNS(string(b))
	}
	if namespace == "" {
		namespace = strings.TrimSpace(getenv("POD_NAMESPACE"))
	}
	if namespace == "" {
		if b, err := readFile(podNamespacePath); err == nil {
			namespace = strings.TrimSpace(string(b))
		}
	}
	return hostcheck.ServiceHosts(service, namespace, domain)
}

// checkPortProxyHostSuffix checks --port-proxy-host-suffix before the server
// starts. An empty suffix leaves the hostname form off and passes. The
// domain of the form serves environment ports only, thus it must not cover a
// name that callers use for the API (portproxy.APIHosts). With an empty
// --atenet-connect the port proxy is off and nothing serves the form: each
// name under the suffix would get the 403 of the Host check, and no log line
// would say why. That is a fault of the start, as a wrong value is.
func checkPortProxyHostSuffix(suffix, atenetConnect string, serviceHosts, allowedHosts []string) error {
	if suffix == "" {
		return nil
	}
	if _, err := portproxy.CheckHostSuffix(suffix, portproxy.APIHosts(serviceHosts, allowedHosts)); err != nil {
		return fmt.Errorf("--port-proxy-host-suffix: %w", err)
	}
	if atenetConnect == "" {
		return fmt.Errorf("--port-proxy-host-suffix %q: the port proxy is off because --atenet-connect is empty, thus no request under the suffix is served; set --atenet-connect, or remove the suffix", suffix)
	}
	return nil
}

// checkListenerFlags checks the TLS and opt-in flags of the -listen listener
// before the server starts. The TLS files come as a pair (CA-1),
// -tls-client-ca-file needs them (CA-5), -insecure-plaintext excludes
// -tls-cert-file (CA-3) and -insecure-no-auth excludes -auth-token-file,
// -auth-tokens-file (CA-47), -tls-client-ca-file and -oidc-config-file
// (CA-4). A loopback address may serve plaintext and unauthenticated
// callers: nothing off the host reaches it. Elsewhere, plaintext needs
// -insecure-plaintext (CA-3) and serving without an authenticator needs
// -insecure-no-auth (CA-4).
func checkListenerFlags(listen, certFile, keyFile, clientCAFile, authTokenFile, authTokensFile, oidcConfigFile string, insecurePlaintext, insecureNoAuth bool) error {
	switch {
	case (certFile == "") != (keyFile == ""):
		return errors.New("-tls-cert-file and -tls-key-file must be set together")
	case clientCAFile != "" && certFile == "":
		return errors.New("-tls-client-ca-file needs -tls-cert-file and -tls-key-file")
	case insecurePlaintext && certFile != "":
		return errors.New("-insecure-plaintext cannot be set with -tls-cert-file")
	case insecureNoAuth && authTokenFile != "":
		return errors.New("-insecure-no-auth cannot be set with -auth-token-file")
	case insecureNoAuth && authTokensFile != "":
		return errors.New("-insecure-no-auth cannot be set with -auth-tokens-file")
	case insecureNoAuth && clientCAFile != "":
		return errors.New("-insecure-no-auth cannot be set with -tls-client-ca-file")
	case insecureNoAuth && oidcConfigFile != "":
		return errors.New("-insecure-no-auth cannot be set with -oidc-config-file")
	}
	if isLoopbackAddr(listen) {
		return nil
	}
	var errs []error
	if certFile == "" && !insecurePlaintext {
		errs = append(errs, fmt.Errorf("-listen %s is not a loopback address and -tls-cert-file is not set: the caller token and all environment data would travel in plaintext. Set -tls-cert-file and -tls-key-file, or -insecure-plaintext to serve plaintext on purpose", listen))
	}
	if authTokenFile == "" && authTokensFile == "" && clientCAFile == "" && oidcConfigFile == "" && !insecureNoAuth {
		errs = append(errs, fmt.Errorf("-listen %s is not a loopback address and no authenticator is set: all gRPC, MCP and port-proxy callers would be unauthenticated. Set -auth-token-file, -auth-tokens-file, -tls-client-ca-file or -oidc-config-file, or -insecure-no-auth to serve them on purpose", listen))
	}
	return errors.Join(errs...)
}

// checkAuthzPolicy refuses -tls-client-ca-file (CA-32) and -oidc-config-file
// (CA-33) without -authz-policy-file: without a policy, each mTLS or OIDC
// caller could use every atespace.
func checkAuthzPolicy(clientCAFile, oidcConfigFile, policyFile string) error {
	if clientCAFile != "" && policyFile == "" {
		return errors.New("-tls-client-ca-file needs -authz-policy-file: without a policy, each client certificate could use every atespace")
	}
	if oidcConfigFile != "" && policyFile == "" {
		return errors.New("-oidc-config-file needs -authz-policy-file: without a policy, each OIDC caller could use every atespace")
	}
	return nil
}

// checkPortCapabilityKeyFile refuses -port-capability-key-file without an
// authenticator (CA-65): without one, the port proxy checks no capability.
func checkPortCapabilityKeyFile(keyFile, authTokenFile, authTokensFile, clientCAFile, oidcConfigFile string) error {
	if keyFile != "" && authTokenFile == "" && authTokensFile == "" && clientCAFile == "" && oidcConfigFile == "" {
		return errors.New("-port-capability-key-file needs -auth-token-file, -auth-tokens-file, -tls-client-ca-file or -oidc-config-file: without an authenticator the port proxy checks no capability")
	}
	return nil
}

// checkProbeRunningBudget refuses a non-positive -probe-running-budget duration.
func checkProbeRunningBudget(d time.Duration) error {
	if d <= 0 {
		return fmt.Errorf("-probe-running-budget %s: want a positive duration", d)
	}
	return nil
}

// otelServiceName is the OpenTelemetry service.name of the API server's spans.
const otelServiceName = "ate-env-api"

func main() {
	var (
		listen            = flag.String("listen", "0.0.0.0:7777", "address to serve the API on")
		ateapi            = flag.String("ateapi", ate.DefaultControlAddr, "address of the ateapi gRPC control plane")
		atenet            = flag.String("atenet", ate.DefaultRouterAddr, "address of the atenet router for the guest's gRPC: its HTTPS listener (443) with -atenet-client-cert, else the plaintext one, which only the test fakes serve")
		atenetConn        = flag.String("atenet-connect", ate.DefaultRouterConnectAddr, "address of the atenet router's CONNECT listener: the TLS one (8444) with -atenet-client-cert, else the plaintext one, which only the test fakes serve; HTTP requests carrying X-Env-Id and X-Env-Port, or to /v1alpha/envs/{id}/ports/{port}/..., are forwarded through it to that port in the environment. Without -auth-token-file the forwarding does not authenticate callers, and it reaches any port of any actor in the atespaces -port-proxy-atespaces names. Empty disables it")
		ppAtespaces       = flag.String("port-proxy-atespaces", ate.DefaultAtespace, "comma-separated atespaces whose environments the port proxy forwards to, or * for any")
		listAtespaces     = flag.String("list-environments-atespaces", listEnvironmentsAtespacesDefault, "comma-separated atespaces whose environments ListEnvironments returns, or * for any; a request for another atespace gets PermissionDenied")
		defaultEgress     = flag.String("default-egress-policy-file", "", "file with the egress policy, as the protobuf JSON of an EgressPolicy, that CreateEnvironment writes for a request without egress_policy, before the environment's first wake; read once at start, and a file that is missing or not valid ends the process. Empty (the default) writes none, and Substrate denies all egress of such an environment. A request's egress_policy replaces this policy, also one with no rules. The policy applies to every such environment in every atespace, and the code in an environment can send data to each host the policy allows: name the hosts tasks install from, and avoid *. Limits: docs/security/threat-model.md")
		egressCacheTTL    = flag.Duration("egress-policy-cache-ttl", apiservice.DefaultEgressPolicyCacheTTL, "the TTL of the egress gateway's policy cache, Substrate's --egress-policy-cache-ttl: set it to the value of your egress gateway. SetEnvironmentEgressPolicy with wait_for_enforcement waits max(TTL + 5s, 7s) after a write that removes access. 0 is valid; a negative value ends the process")
		ppOrigins         = flag.String("port-proxy-trusted-origins", "", "comma-separated browser origins (scheme://host[:port]) whose pages may use the port proxy's path form and hostname form, next to the request's own origin")
		ppHostSuffix      = flag.String("port-proxy-host-suffix", "", "domain name of two labels or more that turns on the port proxy's hostname form: a request whose Host is <port>-<id>.<domain>, or <port>-<id>.<atespace>.<domain>, goes to that environment port with the caller checks of the path form. The domain and every name below it serve environment ports only, never the API. Wildcard DNS for it is provided in front of ate-env-api, and TLS by a front proxy or by a -tls-cert-file certificate that covers *.<domain> and *.<atespace>.<domain>. Empty (the default) turns the form off")
		ppHeaderTimeout   = flag.Duration("port-proxy-response-header-timeout", 0, "how long the port proxy waits for a daemon's response headers; 0 means no limit, and the caller's deadline applies")
		ppWakeWaitCap     = flag.Duration("port-proxy-wake-wait-cap", portproxy.DefaultWakeWaitCap, "the longest the port proxy holds a request that asks for it with the X-Env-Wake-Wait header (whole seconds) while a suspended environment wakes, before it forwards the request; a larger value in the header is cut to this, and a wake that lasts longer gets 503 with Retry-After as without the header. 0 or less turns the hold off; the header is then still validated and not forwarded")
		hostSuffix        = flag.String("host-suffix", ate.DefaultHostSuffix, "atenet router host suffix for actor routing")
		atenetClientCert  = flag.String("atenet-client-cert", "", "PEM credential bundle (certificate chain and key) presented to the atenet router's TLS listeners: the pod identity bundle the kubelet projects. Substrate v0.6.0 serves only those listeners; with this flag, -atenet and -atenet-connect default to them (443 and 8444). The file is re-read at every handshake, so rotation needs no restart")
		atenetCAFile      = flag.String("atenet-ca-file", "", "PEM trust bundle that signs the router's serving certificate (the servicedns bundle); required with -atenet-client-cert")
		atenetServerName  = flag.String("atenet-server-name", "atenet-router.ate-system.svc", "name the router's serving certificate must carry; used with -atenet-client-cert")
		skipVerify        = flag.Bool("skip-verify", true, "skip TLS certificate verification on the control plane connection; ignored with -ateapi-ca-file, and an error when set explicitly next to it")
		ateapiCAFile      = flag.String("ateapi-ca-file", "", "PEM trust bundle that signs the control plane's serving certificate (the servicedns bundle). Set, the connection verifies that certificate for -ateapi-server-name instead of skipping verification. The file is re-read when it changes, so a rotated CA needs no restart")
		ateapiServerName  = flag.String("ateapi-server-name", ate.DefaultControlServerName, "name the control plane's serving certificate must carry; used with -ateapi-ca-file")
		tokenFile         = flag.String("ateapi-token-file", "", "file with a bearer token for the control plane, e.g. a projected ServiceAccount token with the ateapi audience")
		authTokenFile     = flag.String("auth-token-file", "", "file with a bearer token required from gRPC, MCP and port-proxy callers; re-read when the file changes")
		authTokensFile    = flag.String("auth-tokens-file", "", "file of '<name>: <token>' lines, one bearer token per caller; a token authenticates as token:<name>. A name is a DNS label other than static, a token 16 or more characters of letters, digits, -._~+/ before optional trailing =. Re-read when the file changes, keeping the last good tokens on an error. Works next to -auth-token-file, whose token is checked first and stays token:static; a v1 port capability stays keyed with that token, and a v2 port capability of -port-capability-key-file authenticates as token:<name> while that name keeps the token it was signed under. An error with -insecure-no-auth")
		tlsCertFile       = flag.String("tls-cert-file", "", "PEM certificate chain the -listen listener presents; with -tls-key-file, gRPC, MCP, the port proxy and /healthz are served over TLS 1.2 or later. The files are checked at every handshake and parsed again when they change, so a rotation needs no restart; a change that does not load keeps the last good certificate. Empty (the default) serves plaintext, which a -listen address that is not loopback refuses at start without -insecure-plaintext")
		tlsKeyFile        = flag.String("tls-key-file", "", "PEM private key of -tls-cert-file; it can be the same file when that file holds both. Required with -tls-cert-file")
		tlsClientCAFile   = flag.String("tls-client-ca-file", "", "PEM trust bundle for client certificates; it turns on the mTLS authenticator and needs -tls-cert-file. The listener requests a client certificate, a client may send none, and one that does not chain to the bundle fails the handshake. A certificate with exactly one URI SAN, a valid spiffe:// ID, authenticates as mtls:<that URI>; a request with it must carry no other API credential. The file is checked at every handshake and parsed again when it changes, keeping the last good bundle on a parse error; open connections keep their principal until they close, with no CRL or OCSP check. Needs -authz-policy-file")
		oidcConfigFile    = flag.String("oidc-config-file", "", "YAML file of OIDC providers, with the jwtProviders keys of Substrate's ateapi config (name, issuer, audiences, certificateAuthorityFile, discoveryTokenFile); it turns on the OIDC authenticator. A bearer token that is not the -auth-token-file token is verified as an RS256 or ES256 JWT from a provider's issuer, with one of its audiences and 60 s of clock skew, and authenticates as oidc:<name>:<sub>. Keys come from the issuer's discovery jwks_uri, refreshed hourly and on an unknown kid at most once per minute; the last keys serve for 24 hours while refreshes fail. Read once at start; a file that is missing or not valid ends the process. The port proxy refuses to forward a JWT whose iss and aud match a provider. Needs -authz-policy-file")
		authzPolicyFile   = flag.String("authz-policy-file", "", "YAML or JSON file that binds principals to atespaces: bindings, each with members (token:static, token:<name>, anonymous, mtls:<SPIFFE ID>, oidc:<provider>:<sub>, where an mtls: or oidc: member may end in * after a : or / to match a prefix) and atespaces (DNS labels, or * for every atespace). With it, each gRPC call, MCP request and port-proxy request (all three forms, with each port capability authorized on each use as the principal it carries: token:static for a v1 capability, the signed principal for a v2 capability of -port-capability-key-file) needs a binding of its principal and the atespace it acts in, else PermissionDenied or 403 before -port-proxy-atespaces, -list-environments-atespaces, any wake or any dial; GetServerInfo, and ListPlacementDomains without a template or atespace, need a binding of the principal in any atespace. MCP also refuses a non-DNS-label id or atespace with 400 before the lookup. The file is checked on each request and parsed again when it changes; open streams and port-proxy WebSockets stay open, and a change that fails to read or validate keeps the last valid policy and is logged. A file that is not valid at start ends the process. Empty (the default) lets each caller use every atespace, within -port-proxy-atespaces and -list-environments-atespaces")
		insecurePlaintext = flag.Bool("insecure-plaintext", false, "serve plaintext on a non-loopback -listen address on purpose; without this flag and without -tls-cert-file, such an address ends the process at start. An error with -tls-cert-file")
		portCapKeyFile    = flag.String("port-capability-key-file", "", "YAML file of the keys of v2 port capabilities: keys, a list of id (1 to 32 bytes of a-z, 0-9 and -) and secret (standard base64 with padding, 32 bytes or more). The first key signs the capabilities that MintPortCapability returns for the caller's principal (GetServerInfo lists port_capability_mint), and each key verifies. The port proxy authenticates a v2 capability as the principal it carries while the server can still authenticate that principal: token:static and token:<name> with the token it was signed under, mtls: with -tls-client-ca-file, oidc:<provider>: with that provider. Re-read when the file changes, keeping the last valid keys on an error; removing a key revokes the capabilities it signed, and an explicit empty list (keys: []) refuses every v2 capability. A file that is missing or not valid at start ends the process. Needs -auth-token-file, -auth-tokens-file, -tls-client-ca-file or -oidc-config-file")
		insecureNoAuth    = flag.Bool("insecure-no-auth", false, "serve gRPC, MCP and port-proxy callers without authentication, as the principal anonymous, on a non-loopback -listen address on purpose; without this flag and without an authenticator (-auth-token-file, -auth-tokens-file, -tls-client-ca-file, -oidc-config-file), such an address ends the process at start. An error with any of the four")
		wakeBudget        = flag.Duration("wake-budget", apiservice.DefaultWakeBudget, "how long a guest gRPC call waits for a suspended environment to wake before failing; cold image pulls, cross-region snapshot reads and the template's wakeup probe exceed the router's own hold of about 10 s. A port-proxy request waits on the router instead and gets 503 with Retry-After while the wake goes on; this budget applies to it only when the router refuses the tunnel itself")
		wakeRunningBudget = flag.Duration("wake-running-budget", apiservice.DefaultWakeRunningBudget, "how long a guest call waits when the environment is already RUNNING but the router still answers Unavailable (guest not yet listening vs. path down)")
		probeBudget       = flag.Duration("probe-running-budget", apiservice.DefaultProbeRunningBudget, "how long ProbeEnvironment waits for a RUNNING guest to answer (including the first attempt, connection setup, and retries on Unavailable) before returning GUEST_PROBE_UNREACHABLE; 0 or less ends the process")
		wakeStateReadCap  = flag.Duration("wake-state-read-cap", apiservice.DefaultWakeStateReadCap, "how long a control-plane state read may take during a wake before being cut; slower reads leave the state unknown and the wait probes again; 0 or less means the default")
		warmMaxProbes     = flag.Int("warm-max-probes-per-node", apiservice.DefaultWarmMaxProbesPerNode, "most WarmImage probe environments in flight per node of one worker selector, across calls: a round takes nodes x probes_per_node slots on its selector before it creates its probes and gives them back once they are deleted, so a pre-flight that fans out one WarmImage per image puts at most this many first boots (image unpacks) on a node at once; a request's probes_per_node above it is refused, and a round that waits for slots is logged")
		derivedTemplates  = flag.Int("derived-templates-per-atespace", 0, "soft limit on derived ActorTemplates (without delete_time) per atespace before CreateEnvironment, EnsureImageTemplate or WarmImage refuses to create a new one with RESOURCE_EXHAUSTED (no ate-env-start-failure trailer). Existing templates and failed-template recreates still succeed. The count from ListActorTemplates is cached for 10 s per atespace and raised by each template this replica creates, so concurrent creates and other replicas can push an atespace past the limit. 0 (the default) sets no limit; a negative value ends the process")
		maxSnapshots      = flag.Int("max-snapshots-per-atespace", 0, "soft limit on non-golden Substrate tags per atespace (including user snapshots, internal fork-* tags, pending and deleting tags, and non-golden tags of any scope) before CreateSnapshot or a tag-creating ForkEnvironment refuses with RESOURCE_EXHAUSTED. Checked with ListTags before suspending or creating a tag, with or without --environment-store=configmaps; ForkEnvironment with source_snapshot is not blocked. Concurrent creates across requests or replicas can briefly exceed the limit. 0 (the default) sets no limit; a negative value ends the process")
		wakeNoCapGrace    = flag.Duration("wake-no-capacity-grace", 0, "when positive, fail a guest call with RESOURCE_EXHAUSTED (trailer ate-env-start-failure: no-capacity) once the router has said for this long that no worker has room for the environment, or that the environment is larger than every eligible worker, instead of waiting the whole --wake-budget; 0 (the default) keeps waiting, since capacity can come back as nodes scale up or other environments stop, and a larger worker can come")
		allowedHosts      = flag.String("allowed-hosts", "", "comma-separated host names that HTTP callers may send in the Host header, next to IP addresses, localhost, names under .localhost and the names of --service-name, which are always allowed; a leading *. allows the names below it. Other names get 403, which blocks DNS rebinding against the listener, the MCP endpoint and the port proxy. gRPC requests are not checked")
		serviceName       = flag.String("service-name", "ate-env-api", "name of the Kubernetes Service in front of ate-env-api; its in-cluster names are allowed hosts (<name>, <name>.<namespace>, <name>.<namespace>.svc and <name>.<namespace>.svc.<cluster domain>, with the namespace and cluster domain read from /etc/resolv.conf, else the namespace from POD_NAMESPACE). Empty allows none of them")
		maxStreams        = flag.Int("max-concurrent-streams", DefaultMaxConcurrentStreams, "most concurrent HTTP/2 streams (gRPC calls) one client connection may have open; calls beyond it queue in the client. Go's default is 250, which a single trainer process reaches with a few hundred sandboxes, because every exec holds a stream for the whole command and its wake")
		enableTracing     = flag.Bool("enable-tracing", false, "export OpenTelemetry traces over OTLP/gRPC, configured by OTEL_EXPORTER_OTLP_ENDPOINT and OTEL_EXPORTER_OTLP_INSECURE; incoming W3C trace context is continued and passed on to ateapi and the guests")
		metricsAddr       = flag.String("metrics-listen-addr", "", "address to serve Prometheus metrics on, at /metrics, on a listener of its own, e.g. :9090; empty (the default) disables metrics. The listener has no authentication and no Host check: it serves request counts by method and code, atespace names with environment counts by state, and the build version to anyone who can reach it, so bind it where only trusted scrapers can")
		environmentStore  = flag.String("environment-store", "", "where ate-env-api keeps environment and snapshot labels, deadlines, and snapshot deletion records, which Substrate has no field for: empty (the default) keeps none and makes no call to Kubernetes; \"configmaps\" keeps ConfigMaps in the namespace of ate-env-api (also turning on snapshot_policy, deferred DeleteSnapshot, and automatic cleanup of ephemeral fork-* tags), which needs the Role that ate-env manifest --environment-metadata prints")
		storeQPS          = flag.Float64("environment-store-qps", defaultEnvironmentStoreQPS, "with --environment-store=configmaps, the most requests per second this process sends to the Kubernetes API over time; a negative value sets no limit in the client and leaves the limit to the API server (API Priority and Fairness). client-go's own default, 5, is for a command-line tool: at that rate the object deletes of a fleet teardown wait inside DeleteEnvironment")
		storeBurst        = flag.Int("environment-store-burst", defaultEnvironmentStoreBurst, "with --environment-store=configmaps, how many requests to the Kubernetes API this process can send at once before --environment-store-qps applies")
		templateGCIdle    = flag.Duration("template-gc-idle", 0, "delete unused derived ActorTemplates whose effective last use is older than this duration, sweeping every 5m with ±10% jitter. 0 (the default) turns the sweep off. A non-zero value must be at least 1h and needs --environment-store=configmaps. The Substrate token needs global ListActorTemplates and ListTags permissions (global viewer) and DeleteActorTemplate in each swept atespace (atespace editor). Keep node clocks within 30 s across replicas and run the same sweep flags on all replicas. Limits: docs/security/threat-model.md")
		templateGCFailed  = flag.Duration("template-gc-failed-idle", apiservice.DefaultTemplateGCFailedIdle, "with --template-gc-idle, idle threshold for derived ActorTemplates whose golden snapshot failed or is still baking (also requiring create_time older than this duration). Must be at least 20m when --template-gc-idle is set. Ignored when --template-gc-idle is 0")
		templateGCDryRun  = flag.Bool("template-gc-dry-run", false, "with --template-gc-idle, log and count each derived ActorTemplate the sweep would delete (dry_run=\"true\"), clear its marks, and delete no template and no record. Ignored when --template-gc-idle is 0")
		environmentsTTL   = flag.Duration("metrics-environments-ttl", telemetry.DefaultEnvironmentsCacheTTL, "how long ate_env_api_environments serves one read of the control plane (a ListActors per atespace) before a scrape reads it again")
		routerPoolSize    = flag.Int("router-pool-size", defaultRouterPoolSize, "number of persistent round_robin gRPC connections pooled to the atenet router; 0 opens one connection per guest call (defaults to ATE_ENV_ROUTER_POOL_SIZE when the flag is not set, else 4)")
		reactiveWake      = flag.Bool("reactive-wake", defaultReactiveWake, "skip the pre-flight ensureAwake probe for environments cached as awake (defaults to ATE_ENV_REACTIVE_WAKE when the flag is not set, else false); on an environment suspended outside this server, idempotent calls and StartProcess to a guest with start-request-id wake and retry, while SignalProcess and StartProcess to an older guest evict the cache entry and return Unavailable (except StartProcess on pre-guest AssignWorker prerequisite errors, which wake and retry)")
		streamResume      = flag.Bool("stream-output-resume", false, "reopen broken StreamProcessOutput guest streams server-side after at least one message has been forwarded (defaults to ATE_ENV_STREAM_OUTPUT_RESUME when the flag is not set; off by default to avoid multiplying retry budgets with resuming SDKs and to keep per-reopen caller authentication and atespace authorization)")
	)
	flag.Parse()
	// The flag package stops at the first argument that is not a flag, and
	// reads "-flag false" as -flag=true: each later flag would be dropped.
	if flag.NArg() > 0 {
		log.Fatalf("unexpected argument %q: write the value of a boolean flag as -flag=false", flag.Arg(0))
	}

	// exitErr, when set, ends the process with status 1 after every other
	// deferred function (OTel shutdown, client and service Close) has run:
	// this defer is registered first, so it runs last.
	var exitErr error
	var serveErr atomic.Pointer[error]
	defer func() {
		if exitErr != nil {
			log.Fatal(exitErr)
		}
	}()

	// Before the first call to the control plane: a wrong flag value must
	// not wait for Substrate to fail.
	if err := checkEnvironmentStoreFlags(*environmentStore, *storeQPS, *storeBurst); err != nil {
		log.Fatal(err)
	}
	if err := checkTemplateGCFlags(*environmentStore, *templateGCIdle, *templateGCFailed); err != nil {
		log.Fatal(err)
	}
	err := checkListenerFlags(*listen, *tlsCertFile, *tlsKeyFile, *tlsClientCAFile, *authTokenFile, *authTokensFile, *oidcConfigFile, *insecurePlaintext, *insecureNoAuth)
	if err != nil {
		log.Fatal(err)
	}
	if err := checkAuthzPolicy(*tlsClientCAFile, *oidcConfigFile, *authzPolicyFile); err != nil {
		log.Fatal(err)
	}
	if err := checkPortCapabilityKeyFile(*portCapKeyFile, *authTokenFile, *authTokensFile, *tlsClientCAFile, *oidcConfigFile); err != nil {
		log.Fatal(err)
	}
	if err := checkProbeRunningBudget(*probeBudget); err != nil {
		log.Fatal(err)
	}
	var listenerTLS *tls.Config
	if *tlsCertFile != "" {
		if listenerTLS, err = routertls.ServingConfig(*tlsCertFile, *tlsKeyFile, log.Printf); err != nil {
			log.Fatalf("-tls-cert-file and -tls-key-file: %v", err)
		}
	}
	if *tlsClientCAFile != "" {
		if err := routertls.VerifyClientCertificates(listenerTLS, *tlsClientCAFile, log.Printf); err != nil {
			log.Fatalf("-tls-client-ca-file: %v", err)
		}
	}
	if *egressCacheTTL < 0 {
		log.Fatalf("--egress-policy-cache-ttl %s: want 0 or more", *egressCacheTTL)
	}
	if *derivedTemplates < 0 {
		log.Fatalf("--derived-templates-per-atespace %d: want 0 or more", *derivedTemplates)
	}
	if *maxSnapshots < 0 {
		log.Fatalf("-max-snapshots-per-atespace %d: want 0 or more", *maxSnapshots)
	}
	defaultEgressPolicy, err := loadDefaultEgressPolicy(*defaultEgress, os.ReadFile)
	if err != nil {
		log.Fatal(err)
	}
	if defaultEgressPolicy != nil {
		log.Printf("default egress policy from %s, for each environment created without egress_policy: %s", *defaultEgress, apiservice.EgressPolicySummary(defaultEgressPolicy))
	}

	serviceHosts := serviceHostNames(*serviceName, os.ReadFile, os.Getenv)
	if len(serviceHosts) > 0 {
		log.Printf("hostcheck: allowing the Service names %s", strings.Join(serviceHosts, ", "))
	}
	hosts, err := hostcheck.New(append(serviceHosts, hostcheck.ParseList(*allowedHosts)...))
	if err != nil {
		log.Fatalf("--allowed-hosts: %v", err)
	}
	if err := checkPortProxyHostSuffix(*ppHostSuffix, *atenetConn, serviceHosts, hostcheck.ParseList(*allowedHosts)); err != nil {
		log.Fatal(err)
	}
	listScope, err := atespacesFlag("list-environments-atespaces", *listAtespaces)
	if err != nil {
		log.Fatal(err)
	}

	routerPoolSizeVal, reactiveWakeVal, err := resolveGuestRPCOptions(flag.CommandLine, *routerPoolSize, *reactiveWake, os.Getenv)
	if err != nil {
		log.Fatalf("%v", err)
	}
	streamOutputResumeVal, err := resolveStreamOutputResume(flag.CommandLine, *streamResume, os.Getenv)
	if err != nil {
		log.Fatalf("%v", err)
	}

	var staticToken *apiservice.BearerAuth
	if *authTokenFile != "" {
		staticToken, err = apiservice.NewBearerAuthFromFile(*authTokenFile)
		if err != nil {
			log.Fatalf("loading --auth-token-file: %v", err)
		}
	}
	var namedTokens *apiservice.NamedTokens
	if *authTokensFile != "" {
		namedTokens, err = apiservice.NewNamedTokensFromFile(*authTokensFile, log.Printf)
		if err != nil {
			log.Fatalf("-auth-tokens-file: %v", err)
		}
	}
	var oidcAuth *apiservice.OIDCAuth
	if *oidcConfigFile != "" {
		oidcAuth, err = apiservice.NewOIDCAuthFromFile(*oidcConfigFile)
		if err != nil {
			log.Fatalf("-oidc-config-file: %v", err)
		}
	}
	var capKeys *apiservice.PortCapabilityKeys
	if *portCapKeyFile != "" {
		capKeys, err = apiservice.NewPortCapabilityKeysFromFile(*portCapKeyFile, log.Printf)
		if err != nil {
			log.Fatalf("-port-capability-key-file: %v", err)
		}
	}
	callerAuth := apiservice.NewAuthenticator(staticToken, namedTokens, *tlsClientCAFile != "", oidcAuth, capKeys)
	var authz *apiservice.Authorizer
	if *authzPolicyFile != "" {
		if authz, err = apiservice.NewAuthorizer(*authzPolicyFile, log.Printf); err != nil {
			log.Fatalf("-authz-policy-file: %v", err)
		}
		log.Printf("authorization policy from %s", *authzPolicyFile)
	}
	if *enableTracing {
		shutdown, err := telemetry.SetupOTel(context.Background(), otelServiceName)
		if err != nil {
			log.Fatalf("--enable-tracing: %v", err)
		}
		defer shutdown()
		log.Printf("tracing enabled (OTLP endpoint %q)", os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"))
	}
	var metrics *telemetry.Metrics
	if *metricsAddr != "" {
		metrics = telemetry.NewMetrics()
		metrics.SetEnvironmentsCacheTTL(*environmentsTTL)
	}

	// With a client certificate the router is reached on its TLS listeners,
	// the only ones a v0.6.0 Substrate serves; the plaintext defaults are
	// replaced unless the operator named other addresses.
	var routerTLS *tls.Config
	var routerIdentity string
	if *atenetClientCert != "" || *atenetCAFile != "" {
		opts := routertls.Options{
			CredentialBundleFile: *atenetClientCert,
			TrustBundleFile:      *atenetCAFile,
			ServerName:           *atenetServerName,
		}
		cfg, err := opts.Config()
		if err != nil {
			log.Fatalf("router TLS: %v", err)
		}
		routerTLS = cfg
		if routerIdentity, err = opts.Identity(); err != nil {
			log.Fatalf("router TLS: %v", err)
		}
		log.Printf("router TLS: presenting %s to the atenet router, whose --ingress-allowed-spiffe-ids (ATE_INGRESS_ALLOWED_SPIFFE_IDS for ate-setup) must list it", routerIdentity)
		if *atenet == ate.DefaultRouterAddr {
			*atenet = ate.DefaultRouterTLSAddr
		}
		if *atenetConn == ate.DefaultRouterConnectAddr {
			*atenetConn = ate.DefaultRouterConnectTLSAddr
		}
	} else {
		log.Printf("WARNING: no -atenet-client-cert: dialing the router's plaintext listeners (%s, CONNECT %q), which no Substrate release serves since v0.6.0; only the test fakes do", *atenet, *atenetConn)
	}

	controlTLS, err := ate.ControlTLSConfig(flag.CommandLine, "skip-verify", *ateapiCAFile, *ateapiServerName)
	if err != nil {
		log.Fatalf("control plane TLS: %v", err)
	}
	if controlTLS == nil && *skipVerify {
		log.Printf("WARNING: no -ateapi-ca-file: the control plane's certificate is not verified, and a peer that intercepts the connection can read the -ateapi-token-file token")
	}

	client, err := ate.New(ate.Options{
		ControlAddr:     *ateapi,
		RouterAddr:      *atenet,
		HostSuffix:      *hostSuffix,
		SkipVerify:      *skipVerify,
		TLSConfig:       controlTLS,
		BearerTokenFile: *tokenFile,
		RouterTLS:       routerTLS,
		EnableTracing:   *enableTracing,
	})
	if err != nil {
		log.Fatalf("creating env client: %v", err)
	}
	defer client.Close()

	// Create the default atespace up front so ActorTemplates can be registered
	// before the first environment is created (templates live in an atespace).
	// Bounded so a hung control plane fails the pod instead of leaving it
	// unlistening; the restart backoff retries until Substrate answers.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	if err := client.EnsureAtespace(ctx, ate.DefaultAtespace); err != nil {
		log.Fatalf("ensuring default atespace %q: %v", ate.DefaultAtespace, err)
	}
	cancel()
	log.Printf("default atespace %q ready", ate.DefaultAtespace)

	apisvc := apiservice.New(client, *atenet, *hostSuffix)
	apisvc.WakeBudget = *wakeBudget
	apisvc.WakeRunningBudget = *wakeRunningBudget
	apisvc.ProbeRunningBudget = *probeBudget
	apisvc.WakeNoCapacityGrace = *wakeNoCapGrace
	apisvc.WakeStateReadCap = *wakeStateReadCap
	apisvc.WarmMaxProbesPerNode = *warmMaxProbes
	apisvc.DerivedTemplatesPerAtespace = *derivedTemplates
	apisvc.MaxSnapshotsPerAtespace = *maxSnapshots
	apisvc.ListEnvironmentsAtespaces = listScope
	apisvc.DefaultEgressPolicy = defaultEgressPolicy
	apisvc.EgressPolicyCacheTTL = *egressCacheTTL
	apisvc.Info = apiservice.ServerInfo{
		Version:   buildVersion(),
		PortProxy: *atenetConn != "",
	}
	apisvc.PortCapabilityKeys = capKeys
	var ppAtespaceList []string
	if *atenetConn != "" {
		if ppAtespaceList, err = atespacesFlag("port-proxy-atespaces", *ppAtespaces); err != nil {
			log.Fatalf("port proxy: %v", err)
		}
		apisvc.PortProxyAtespaces = ppAtespaceList
	}
	apisvc.RouterTLS = routerTLS
	apisvc.RouterIdentity = routerIdentity
	apisvc.Metrics = metrics
	apisvc.RouterPoolSize = routerPoolSizeVal
	apisvc.ReactiveWake = reactiveWakeVal
	apisvc.StreamOutputResume = streamOutputResumeVal
	if apisvc.RouterPoolSize > 0 || apisvc.ReactiveWake || apisvc.StreamOutputResume {
		log.Printf("guest RPC optimization enabled: router_pool_size=%d reactive_wake=%v stream_output_resume=%v", apisvc.RouterPoolSize, apisvc.ReactiveWake, apisvc.StreamOutputResume)
	}
	defer apisvc.Close()

	grpcServer := grpc.NewServer(grpcServerOptions(callerAuth, authz, metrics, *enableTracing)...)
	apisvc.Register(grpcServer)

	var mcpHandler http.Handler = mcp.NewHandler(client)
	if authz != nil {
		mcpHandler = authz.WrapMCP(mcpHandler)
	}
	mcpHandler = callerAuth.WrapHTTP(mcpHandler)

	var metricsSrv *http.Server
	var metricsErr <-chan error
	if metrics != nil {
		metrics.InitMethods(grpcServer.GetServiceInfo())
		metrics.InitAtespace(ate.DefaultAtespace)
		metrics.SetEnvironmentSource(apisvc.EnvironmentCounts)
		// A bind failure returns through main, so the deferred OTel
		// shutdown and apisvc.Close still run.
		metricsSrv, metricsErr, err = serveMetrics(*metricsAddr, metrics.Handler())
		if err != nil {
			exitErr = err
			return
		}
		log.Printf("metrics listening on %s (no authentication, no Host check)", metricsSrv.Addr)
	}

	// The Host check wraps the HTTP routes (/healthz, MCP and the port
	// proxy), while the gRPC route on / stays unwrapped. /healthz needs no
	// credential and runs no policy check (CA-36).
	mux := http.NewServeMux()
	mux.Handle("GET /healthz", hosts.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "ok\n")
	})))
	mux.Handle("/v1alpha/envs/{id}/mcp", hosts.Wrap(mcpHandler))
	mux.Handle("/", grpcServer)

	// Requests that name an environment port go to the port proxy before
	// anything else, whatever their path: the path belongs to the daemon.
	var handler http.Handler = mux
	if *atenetConn != "" {
		origins := splitCSV(*ppOrigins)
		ppOpts := portproxy.Options{
			ConnectAddr:           *atenetConn,
			TLS:                   routerTLS,
			HostSuffix:            *hostSuffix,
			DefaultAtespace:       ate.DefaultAtespace,
			ResponseHeaderTimeout: *ppHeaderTimeout,
			TrustedOrigins:        origins,
			PortHostSuffix:        *ppHostSuffix,
			WakeBudget:            *wakeBudget,
			WakeWaitCap:           *ppWakeWaitCap,
			Atespaces:             ppAtespaceList,
		}
		if metrics != nil {
			// A first contact through the port proxy ends create_to_ready too.
			ppOpts.OnConnected = apisvc.ObserveFirstContact
			ppOpts.OnCrashed = apisvc.ObserveCrashedContact
		}
		pp, err := portproxy.New(portProxyOptions(ppOpts, apisvc, callerAuth, authz))
		if err != nil {
			log.Fatalf("port proxy: %v", err)
		}
		// Header form, path form (/v1alpha/envs/{id}/ports/{port}/...) and,
		// with -port-proxy-host-suffix, hostname form. The Host check lets
		// the names of the hostname form pass on the proxy's route only.
		handler = portproxy.Dispatch(pp, mux, hosts.WrapFor(pp.ServesHost))
	}

	srv := newHTTPServer(*listen, handler, *maxStreams, listenerTLS)

	// The first signal starts the shutdown, and a signal during the shutdown
	// ends the process at once (AE-43). The channel has room for both, so a
	// second signal that comes right after the first is not lost.
	sigs := make(chan os.Signal, 2)
	signal.Notify(sigs, os.Interrupt, syscall.SIGTERM)
	ctx, stop := shutdownContext(sigs, exitOnSignal)
	defer stop()

	// The stores start before the listener, thus no request sees a server
	// whose store is not ready.
	if *environmentStore == environmentStoreConfigMaps {
		maps, namespace, err := newEnvironmentStoreClient(*storeQPS, *storeBurst)
		if err != nil {
			exitErr = fmt.Errorf("--environment-store: %w", err)
			return
		}
		if err := startEnvironmentStores(ctx, maps, namespace, apisvc, *templateGCIdle, *templateGCFailed, *templateGCDryRun); err != nil {
			exitErr = err
			return
		}
	}

	// A metrics server that stops with an error stops the API server too.
	// main returns after that, so the deferred functions run, and exits
	// non-zero through exitErr.
	if metricsErr != nil {
		go func() {
			if err, ok := <-metricsErr; ok {
				serveErr.Store(&err)
				stop()
			}
		}()
	}

	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		exitErr = fmt.Errorf("server error: %w", err)
		return
	}
	log.Printf("ate-env-api %s listening on %s (TLS %v, ateapi %s, atenet %s, atenet CONNECT %q, router TLS %v)", apisvc.Info.Version, ln.Addr(), listenerTLS != nil, *ateapi, *atenet, *atenetConn, routerTLS != nil)
	if err := serveAndDrain(ctx, srv, ln, metricsSrv, shutdownDrainTimeout); err != nil {
		exitErr = fmt.Errorf("server error: %w", err)
		return
	}
	if err := serveErr.Load(); err != nil {
		exitErr = *err
	}
}

// shutdownContext returns a context that ends at the first signal on sigs or
// when stop is called, whichever comes first. Each of them starts the
// shutdown of main. The next signal on sigs after that goes to again, which
// in main ends the process (AE-43).
//
// main does not use signal.NotifyContext with a stop after the first signal
// for this: the stop runs in a goroutine of its own, and a second signal that
// comes before it is caught and dropped.
func shutdownContext(sigs <-chan os.Signal, again func(os.Signal)) (ctx context.Context, stop context.CancelFunc) {
	ctx, stop = context.WithCancel(context.Background())
	go func() {
		select {
		case sig := <-sigs:
			if ctx.Err() != nil {
				// stop came first, so this signal is during the shutdown.
				again(sig)
				return
			}
			stop()
		case <-ctx.Done():
		}
		again(<-sigs)
	}()
	return ctx, stop
}

// exitOnSignal ends the process at once, with no drain and no cleanup. The
// exit status is 128 plus the signal number, as a shell reports a process
// that a signal ended: 143 for SIGTERM and 130 for an interrupt. The status
// is the same when ate-env-api is PID 1 of its container, as it is in its
// pod, where the kernel does not apply the default action of a signal.
func exitOnSignal(sig os.Signal) {
	log.Printf("shutting down: got %v during the shutdown, exiting at once", sig)
	status := 1
	if n, ok := sig.(syscall.Signal); ok {
		status = 128 + int(n)
	}
	os.Exit(status)
}

// shutdownDrainTimeout is how long ate-env-api waits for the requests in
// flight after SIGTERM or an interrupt, before it closes their connections.
// The Deployment of `ate-env manifest` sets no terminationGracePeriodSeconds,
// so the kubelet sends SIGKILL 30 seconds after SIGTERM, the Kubernetes
// default. 20 seconds leave 10 for what main runs after the drain: the OTel
// flush, which takes up to 5 seconds, and the Close of the clients.
const shutdownDrainTimeout = 20 * time.Second

// serveAndDrain serves srv on ln until the server fails or ctx is done. A
// failure of the server is returned at once (AE-42).
//
// When ctx is done, srv.Shutdown closes the listener, sends GOAWAY on each
// HTTP/2 connection and waits for the open requests, for at most drainTimeout
// (AE-40). The gRPC server is mounted on srv with ServeHTTP, so srv owns its
// connections and this shutdown is the shutdown of the gRPC server too.
// GracefulStop and Stop on a gRPC server mounted that way end each open call
// at once, so main calls neither. A call that sent no response headers gets
// Unknown (#250). A stream that sent headers gets Internal ("server closed
// the stream without sending trailers").
//
// A request that is still open after drainTimeout gets its connection closed
// (AE-41), which a gRPC client reports as Unavailable. The metrics server
// shuts down next, inside the same deadline, and a scrape that is still open
// at the deadline gets its connection closed too. net/http does not track a
// hijacked connection, such as a WebSocket through the port proxy: it stays
// open during the wait and ends when the process exits.
//
// In main, ctx also stops the informers and sweeps of the environment store,
// the snapshot store, and, when --template-gc-idle is set, the template store.
// A request that drains reads caches of those stores that get no more updates.
//
// serveAndDrain returns after the shutdown is complete, so main does not
// exit while requests drain. A shutdown is not an error.
func serveAndDrain(ctx context.Context, srv *http.Server, ln net.Listener, metricsSrv *http.Server, drainTimeout time.Duration) error {
	served := make(chan error, 1)
	go func() {
		if srv.TLSConfig != nil {
			// The certificate comes from srv.TLSConfig.GetCertificate.
			served <- srv.ServeTLS(ln, "", "")
		} else {
			served <- srv.Serve(ln)
		}
	}()
	select {
	case err := <-served:
		return err
	case <-ctx.Done():
	}

	log.Printf("shutting down: waiting up to %s for the requests in flight", drainTimeout)
	sctx, cancel := context.WithTimeout(context.Background(), drainTimeout)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		log.Printf("shutting down: closing the connections that are still open: %v", err)
		if err := srv.Close(); err != nil {
			log.Printf("shutting down: %v", err)
		}
	}
	if metricsSrv != nil {
		if err := metricsSrv.Shutdown(sctx); err != nil {
			log.Printf("shutting down: metrics server: closing the connections that are still open: %v", err)
			if err := metricsSrv.Close(); err != nil {
				log.Printf("shutting down: metrics server: %v", err)
			}
		}
	}
	if err := <-served; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// metricsReadHeaderTimeout bounds how long the metrics listener waits for a
// request's headers, so idle or slow connections do not pile up.
const metricsReadHeaderTimeout = 5 * time.Second

// serveMetrics binds addr and serves handler at /metrics on it, on a server
// of its own with no authentication and no Host check. A bind failure is
// returned at once. An error that stops the server later is sent on the
// returned channel, which is closed when the server stops.
func serveMetrics(addr string, handler http.Handler) (*http.Server, <-chan error, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, nil, fmt.Errorf("metrics listener %s: %w", addr, err)
	}
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", handler)
	srv := &http.Server{Addr: ln.Addr().String(), Handler: mux, ReadHeaderTimeout: metricsReadHeaderTimeout}
	errc := make(chan error, 1)
	go func() {
		defer close(errc)
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errc <- fmt.Errorf("metrics server error: %w", err)
		}
	}()
	return srv, errc, nil
}

// The rate limit of the environment store's Kubernetes client, set on
// purpose: client-go's default (5 requests per second, a burst of 10) is for
// a command-line tool, and the store deletes one object inside each
// DeleteEnvironment of an environment that has one. At the default, 200 such
// deletes at once serve 59 objects in the 10 s that DeleteEnvironment gives
// the object delete and leave 141 to the orphan sweep; at these values all
// 200 end in 2 s (measured against a local HTTP server).
const (
	defaultEnvironmentStoreQPS   = 50
	defaultEnvironmentStoreBurst = 100
)

// loadDefaultEgressPolicy reads the policy of --default-egress-policy-file
// (EG-23). An empty path means no default, and returns nil.
func loadDefaultEgressPolicy(path string, readFile func(string) ([]byte, error)) (*ateenvv1alpha.EgressPolicy, error) {
	if path == "" {
		return nil, nil
	}
	data, err := readFile(path)
	if err != nil {
		return nil, fmt.Errorf("--default-egress-policy-file: %w", err)
	}
	policy, err := apiservice.ParseDefaultEgressPolicy(data)
	if err != nil {
		return nil, fmt.Errorf("--default-egress-policy-file %s: %w", path, err)
	}
	return policy, nil
}

// environmentStoreConfigMaps is the value of --environment-store that turns
// the store on.
const environmentStoreConfigMaps = "configmaps"

// checkEnvironmentStoreFlags checks the flags of the environment store. It
// needs nothing but the flag values, thus main calls it before the first
// call to the control plane.
func checkEnvironmentStoreFlags(store string, qps float64, burst int) error {
	switch store {
	case "":
		return nil
	case environmentStoreConfigMaps:
	default:
		return fmt.Errorf("--environment-store %q: want %q or empty", store, environmentStoreConfigMaps)
	}
	// client-go reads a zero rate or burst as its own default, 5 and 10.
	if qps == 0 {
		return errors.New("--environment-store-qps 0: want a rate above zero, or a negative value for no limit in the client")
	}
	if qps > 0 && burst < 1 {
		return fmt.Errorf("--environment-store-burst %d: want at least 1", burst)
	}
	return nil
}

// checkTemplateGCFlags checks the template GC flags before the server dials
// the control plane (TG-36, TG-37, TG-43). When idle is zero, failedIdle is
// ignored so operators can turn the sweep off by setting --template-gc-idle=0.
func checkTemplateGCFlags(store string, idle, failedIdle time.Duration) error {
	if idle == 0 {
		return nil
	}
	if idle < apiservice.MinTemplateGCIdle {
		return fmt.Errorf("--template-gc-idle %s: want 0 or at least %s", idle, apiservice.MinTemplateGCIdle)
	}
	if store != environmentStoreConfigMaps {
		return fmt.Errorf("--template-gc-idle needs --environment-store=%s", environmentStoreConfigMaps)
	}
	if failedIdle < apiservice.MinTemplateGCFailedIdle {
		return fmt.Errorf("--template-gc-failed-idle %s: want at least %s when --template-gc-idle is set", failedIdle, apiservice.MinTemplateGCFailedIdle)
	}
	return nil
}

// environmentStoreClientConfig returns config with the rate limit of the
// environment store. A negative qps sets no limit in the client; the API
// server's own limit (API Priority and Fairness) then is the only one.
func environmentStoreClientConfig(config *rest.Config, qps float64, burst int) *rest.Config {
	c := rest.CopyConfig(config)
	if qps < 0 {
		// client-go reads a negative QPS as "no client-side limit".
		c.QPS, c.Burst = -1, 0
		return c
	}
	c.QPS, c.Burst = float32(qps), burst
	return c
}

// newEnvironmentStoreClient returns the ConfigMaps client and namespace that
// ate-env-api runs in. The namespace is POD_NAMESPACE, else the ServiceAccount
// namespace file.
func newEnvironmentStoreClient(qps float64, burst int) (corev1client.ConfigMapInterface, string, error) {
	namespace := strings.TrimSpace(os.Getenv("POD_NAMESPACE"))
	if namespace == "" {
		if b, err := os.ReadFile(podNamespacePath); err == nil {
			namespace = strings.TrimSpace(string(b))
		}
	}
	if namespace == "" {
		return nil, "", errors.New("the namespace of ate-env-api is not known: set POD_NAMESPACE")
	}
	config, err := rest.InClusterConfig()
	if err != nil {
		return nil, "", fmt.Errorf("the Kubernetes API of the cluster: %w", err)
	}
	client, err := corev1client.NewForConfig(environmentStoreClientConfig(config, qps, burst))
	if err != nil {
		return nil, "", err
	}
	return client.ConfigMaps(namespace), namespace, nil
}

// startEnvironmentStores starts the environment store, the snapshot store,
// and, when idle is positive, the template store on the same
// ConfigMapInterface so they share one rate limiter. A first list that does
// not succeed in envstore.SyncTimeout returns an error before any store is
// assigned or any sweep starts; canceling ctx stops all started informers and
// sweeps.
func startEnvironmentStores(ctx context.Context, maps corev1client.ConfigMapInterface, namespace string, apisvc *apiservice.Server, idle, failedIdle time.Duration, dryRun bool) error {
	store := envstore.New(maps, namespace)
	if err := store.Run(ctx, envstore.SyncTimeout); err != nil {
		return fmt.Errorf("--environment-store: %w", err)
	}
	snapshotStore := snapstore.New(maps, namespace)
	if err := snapshotStore.Run(ctx, envstore.SyncTimeout); err != nil {
		return fmt.Errorf("--environment-store: %w", err)
	}
	var templateStore *envstore.TemplateStore
	if idle > 0 {
		templateStore = envstore.NewTemplateStore(maps, namespace)
		if err := templateStore.Run(ctx, envstore.SyncTimeout); err != nil {
			return fmt.Errorf("--template-gc-idle: %w", err)
		}
	}
	apisvc.Store = store
	apisvc.SnapshotStore = snapshotStore
	if templateStore != nil {
		apisvc.TemplateStore = templateStore
		apisvc.TemplateGCIdle = idle
		apisvc.TemplateGCFailedIdle = failedIdle
		apisvc.TemplateGCDryRun = dryRun
		log.Printf("template GC enabled: idle=%s failed_idle=%s dry_run=%v", idle, failedIdle, dryRun)
	}
	go envstore.RunSweep(ctx, apisvc.Sweep)
	if templateStore != nil {
		go apisvc.RunTemplateGCSweep(ctx)
	}
	return nil
}

// grpcServerOptions returns the interceptor chain of the API's gRPC server.
// Authentication runs first, so an unauthenticated caller learns nothing from
// the unknown-field check. It puts the caller's principal in the context and
// on the server span of tracing. The policy check of authz, when set, runs
// next, before the handler and the unknown-field check (CA-28).
func grpcServerOptions(callerAuth *apiservice.Authenticator, authz *apiservice.Authorizer, metrics *telemetry.Metrics, tracing bool) []grpc.ServerOption {
	var opts []grpc.ServerOption
	if tracing {
		opts = append(opts, grpc.StatsHandler(otelgrpc.NewServerHandler()))
	}
	var unary []grpc.UnaryServerInterceptor
	var stream []grpc.StreamServerInterceptor
	// Metrics run before auth so rejected calls are counted too.
	if metrics != nil {
		unary = append(unary, metrics.UnaryServerInterceptor())
		stream = append(stream, metrics.StreamServerInterceptor())
	}
	unary = append(unary, callerAuth.UnaryInterceptor())
	stream = append(stream, callerAuth.StreamInterceptor())
	if authz != nil {
		unary = append(unary, authz.UnaryInterceptor())
		stream = append(stream, authz.StreamInterceptor())
	}
	unary = append(unary, unknownfields.UnaryServerInterceptor())
	stream = append(stream, unknownfields.StreamServerInterceptor())
	return append(opts, grpc.ChainUnaryInterceptor(unary...), grpc.ChainStreamInterceptor(stream...))
}

// DefaultMaxConcurrentStreams is the default -max-concurrent-streams. Each
// in-flight exec holds one stream for the whole command, including the wait
// for a suspended environment to wake, so one trainer process with a few
// hundred sandboxes reaches Go's built-in limit of 250 and its further calls
// queue in the client before ate-env-api sees them.
const DefaultMaxConcurrentStreams = 4096

// listenReadHeaderTimeout bounds the TLS handshake and the headers of each
// HTTP/1.1 request on the -listen listener, so a client that connects and
// sends nothing does not hold a goroutine. The server sets no ReadTimeout or
// WriteTimeout: those would end long gRPC streams and port-proxy tunnels.
const listenReadHeaderTimeout = 10 * time.Second

// newHTTPServer serves handler on addr over HTTP/1.1 (for /healthz and the
// /v1alpha/ HTTP endpoints) and HTTP/2 (for the gRPC services) on one
// listener, allowing maxStreams concurrent HTTP/2 streams per client
// connection (Go's default when maxStreams <= 0). With tlsConfig the server
// speaks TLS only (serve it with ServeTLS); without it, HTTP/2 is
// unencrypted (h2c). The handshake and HTTP/1.1 request headers have
// listenReadHeaderTimeout each.
func newHTTPServer(addr string, handler http.Handler, maxStreams int, tlsConfig *tls.Config) *http.Server {
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	if tlsConfig != nil {
		protocols.SetHTTP2(true)
	} else {
		protocols.SetUnencryptedHTTP2(true)
	}
	srv := &http.Server{
		Addr:              addr,
		Handler:           handler,
		Protocols:         &protocols,
		TLSConfig:         tlsConfig,
		ReadHeaderTimeout: listenReadHeaderTimeout,
	}
	if maxStreams > 0 {
		srv.HTTP2 = &http.HTTP2Config{MaxConcurrentStreams: maxStreams}
	}
	return srv
}

// portProxyOptions adds what the port proxy takes from the API server to
// base: the state read that makes a crashed or deleted environment fail at
// once, the wake wait that holds a request with X-Env-Wake-Wait, the caller
// checks of callerAuth when it has an authenticator (-auth-token-file,
// -auth-tokens-file, -tls-client-ca-file or -oidc-config-file), and the policy check of authz
// when -authz-policy-file is set (CA-10).
func portProxyOptions(base portproxy.Options, apisvc *apiservice.Server, callerAuth *apiservice.Authenticator, authz *apiservice.Authorizer) portproxy.Options {
	base.ActorState = apisvc.ActorState
	base.Wake = apisvc.Wake
	if callerAuth.Enabled() {
		base.Authenticate = callerAuth.AuthenticatePortProxy
		base.AuthenticateCapability = callerAuth.CheckCapability
		base.CheckForwardedAuthorization = callerAuth.CheckForwardedAuthorization
	}
	if authz != nil {
		base.Authorize = authz.AuthorizePortProxy
	}
	return base
}

const (
	defaultRouterPoolSize = 4
	defaultReactiveWake   = false
)

// resolveGuestRPCOptions resolves -router-pool-size and -reactive-wake, giving
// explicit CLI flags priority over ATE_ENV_ROUTER_POOL_SIZE and
// ATE_ENV_REACTIVE_WAKE and rejecting unparseable or negative values.
func resolveGuestRPCOptions(fs *flag.FlagSet, flagPoolSize int, flagReactiveWake bool, getenv func(string) string) (int, bool, error) {
	explicit := make(map[string]bool)
	if fs != nil {
		fs.Visit(func(f *flag.Flag) {
			explicit[f.Name] = true
		})
	}

	poolSize := flagPoolSize
	if !explicit["router-pool-size"] {
		if v := strings.TrimSpace(getenv("ATE_ENV_ROUTER_POOL_SIZE")); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil {
				return 0, false, fmt.Errorf("ATE_ENV_ROUTER_POOL_SIZE=%q: %w", v, err)
			}
			poolSize = n
		}
	}
	if poolSize < 0 {
		return 0, false, fmt.Errorf("-router-pool-size must be >= 0, got %d", poolSize)
	}

	reactive := flagReactiveWake
	if !explicit["reactive-wake"] {
		if v := strings.TrimSpace(getenv("ATE_ENV_REACTIVE_WAKE")); v != "" {
			b, err := strconv.ParseBool(v)
			if err != nil {
				return 0, false, fmt.Errorf("ATE_ENV_REACTIVE_WAKE=%q: %w", v, err)
			}
			reactive = b
		}
	}
	return poolSize, reactive, nil
}

// resolveStreamOutputResume resolves -stream-output-resume, giving an explicit
// CLI flag priority over ATE_ENV_STREAM_OUTPUT_RESUME and rejecting unparseable
// boolean values.
func resolveStreamOutputResume(fs *flag.FlagSet, flagResume bool, getenv func(string) string) (bool, error) {
	explicit := false
	if fs != nil {
		fs.Visit(func(f *flag.Flag) {
			if f.Name == "stream-output-resume" {
				explicit = true
			}
		})
	}
	if explicit {
		return flagResume, nil
	}
	if v := strings.TrimSpace(getenv("ATE_ENV_STREAM_OUTPUT_RESUME")); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return false, fmt.Errorf("ATE_ENV_STREAM_OUTPUT_RESUME=%q: %w", v, err)
		}
		return b, nil
	}
	return flagResume, nil
}
