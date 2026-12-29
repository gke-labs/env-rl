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
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"path"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	k8svalidation "k8s.io/apimachinery/pkg/util/validation"
)

// What the NetworkPolicy of ate-env-api admits to and from Substrate
// (docs/plans/manifest-hardening). A rule matches the pod port after
// Service DNAT, thus the router rule names the router's container ports:
// https (8443, behind Service port 443) and connect-tls (8444).
// ate-api-server serves 443 on an unnamed container port.
const (
	substrateNamespace       = "ate-system"
	ateAPIServerApp          = "ate-api-server"
	ateAPIServerPort         = 443
	routerApp                = "atenet-router"
	routerHTTPSPortName      = "https"
	routerConnectTLSPortName = "connect-tls"
	dnsPort                  = 53
	// substrateWorkerPoolLabel is the label atecontroller sets on each
	// worker pod. The ingress peer of --network-policy-ingress-namespaces
	// excludes such pods, as Substrate's own ate-api-server policy does.
	substrateWorkerPoolLabel = "ate.dev/worker-pool"
)

// networkPolicyNote is the note "ate-env manifest --network-policy" writes
// to stderr (MH-15).
const networkPolicyNote = "note: the NetworkPolicy ate-env-api takes effect only where the cluster's network plugin enforces NetworkPolicy; elsewhere it blocks nothing\n"

// ipBlockPeer is one --network-policy-kube-api or --network-policy-oidc-issuer
// value: a CIDR and TCP port rendered as an ipBlock egress rule.
type ipBlockPeer struct {
	cidr string
	port int32
}

// validateNetworkPolicy checks the NetworkPolicy flags that do not depend on
// --api-oidc-config-file and parses their values into c. changed reports
// whether a flag was set on the command line. validateNetworkPolicyPeers runs
// after readOIDCConfig to validate --network-policy-kube-api and
// --network-policy-oidc-issuer against the parsed OIDC providers.
func (c *manifestConfig) validateNetworkPolicy(changed func(string) bool) error {
	if !c.networkPolicy {
		for _, f := range []string{"network-policy-ingress-namespaces", "network-policy-kube-api", "network-policy-oidc-issuer"} {
			if changed(f) {
				return fmt.Errorf("--%s needs --network-policy", f)
			}
		}
		return nil
	}
	if !c.routerTLS {
		return errors.New("--network-policy needs --api-router-tls: the policy admits the router's TLS ports only, and --api-router-tls=false dials the plaintext ports that only the test fakes serve")
	}
	if changed("network-policy-ingress-namespaces") && len(c.networkPolicyIngressNamespaces) == 0 {
		return errors.New("--network-policy-ingress-namespaces is empty; omit it to admit the API port from any source")
	}
	for _, ns := range c.networkPolicyIngressNamespaces {
		if errs := k8svalidation.IsDNS1123Label(ns); len(errs) > 0 {
			return fmt.Errorf("--network-policy-ingress-namespaces %q: %s", ns, strings.Join(errs, ", "))
		}
	}
	if c.enableTracing && c.otlpEndpoint != "" {
		port, err := otlpEndpointPort(c.otlpEndpoint)
		if err != nil {
			return fmt.Errorf("--otlp-endpoint %q with --network-policy: %w", c.otlpEndpoint, err)
		}
		c.otlpPort = port
	}
	return nil
}

// validateNetworkPolicyPeers checks --network-policy-kube-api and
// --network-policy-oidc-issuer after readOIDCConfig has populated
// oidcDiscovery and oidcExternal.
func (c *manifestConfig) validateNetworkPolicyPeers(changed func(string) bool) error {
	if !c.networkPolicy {
		return nil
	}
	if err := c.parseKubeAPIPeers(changed("network-policy-kube-api")); err != nil {
		return err
	}
	return c.parseOIDCIssuerPeers(changed("network-policy-oidc-issuer"))
}

// parseKubeAPIPeers parses --network-policy-kube-api, which --network-policy
// requires with --environment-metadata or a cluster-issuer provider in
// --api-oidc-config-file, and refuses when neither is set (MH-10).
func (c *manifestConfig) parseKubeAPIPeers(set bool) error {
	if !c.environmentMetadata && !c.oidcDiscovery {
		if set {
			return errors.New("--network-policy-kube-api needs --environment-metadata or a cluster-issuer provider in --api-oidc-config-file: without either, ate-env-api does not call the Kubernetes API")
		}
		return nil
	}
	if len(c.networkPolicyKubeAPIValues) == 0 {
		switch {
		case c.environmentMetadata && c.oidcDiscovery:
			return errors.New("--network-policy with --environment-metadata and a cluster-issuer provider in --api-oidc-config-file needs --network-policy-kube-api: the address and port of the Kubernetes API endpoints (kubectl get endpointslice kubernetes -n default), e.g. 10.0.0.2:443")
		case c.oidcDiscovery:
			return errors.New("--network-policy with a cluster-issuer provider in --api-oidc-config-file needs --network-policy-kube-api: the address and port of the Kubernetes API endpoints (kubectl get endpointslice kubernetes -n default), e.g. 10.0.0.2:443")
		default:
			return errors.New("--network-policy with --environment-metadata needs --network-policy-kube-api: the address and port of the Kubernetes API endpoints (kubectl get endpointslice kubernetes -n default), e.g. 10.0.0.2:443")
		}
	}
	c.networkPolicyKubeAPI = nil
	for _, v := range c.networkPolicyKubeAPIValues {
		peer, err := parseIPBlockPeer(v)
		if err != nil {
			return fmt.Errorf("--network-policy-kube-api %q: %w", v, err)
		}
		c.networkPolicyKubeAPI = append(c.networkPolicyKubeAPI, peer)
	}
	return nil
}

// parseOIDCIssuerPeers parses --network-policy-oidc-issuer, which
// --network-policy requires when --api-oidc-config-file configures an external
// provider (not using oidcDiscoveryTokenFile), and refuses otherwise (MH-17).
func (c *manifestConfig) parseOIDCIssuerPeers(set bool) error {
	if !c.oidcExternal {
		if set {
			return errors.New("--network-policy-oidc-issuer needs an external provider in --api-oidc-config-file (a provider not using " + oidcDiscoveryTokenFile + "; cluster-issuer providers use --network-policy-kube-api)")
		}
		return nil
	}
	if len(c.networkPolicyOIDCIssuerValues) == 0 {
		return errors.New("--network-policy with an external provider in --api-oidc-config-file needs --network-policy-oidc-issuer: the address and port (or CIDR:port) of each OIDC issuer and jwks_uri endpoint, e.g. 203.0.113.10:443")
	}
	c.networkPolicyOIDCIssuer = nil
	for _, v := range c.networkPolicyOIDCIssuerValues {
		peer, err := parseIPBlockPeer(v)
		if err != nil {
			return fmt.Errorf("--network-policy-oidc-issuer %q: %w", v, err)
		}
		c.networkPolicyOIDCIssuer = append(c.networkPolicyOIDCIssuer, peer)
	}
	return nil
}

// parseIPBlockPeer parses IP:port, CIDR:port, [IPv6]:port or
// [IPv6 CIDR]:port. A bare IP becomes a /32 or /128.
func parseIPBlockPeer(v string) (ipBlockPeer, error) {
	host, portText, err := net.SplitHostPort(v)
	if err != nil {
		return ipBlockPeer{}, fmt.Errorf("want IP:port, CIDR:port, [IPv6]:port or [IPv6 CIDR]:port: %w", err)
	}
	port, err := parsePort(portText)
	if err != nil {
		return ipBlockPeer{}, err
	}
	var prefix netip.Prefix
	if strings.Contains(host, "/") {
		prefix, err = netip.ParsePrefix(host)
		if err != nil {
			return ipBlockPeer{}, err
		}
		if prefix != prefix.Masked() {
			return ipBlockPeer{}, fmt.Errorf("%s has bits set past its prefix length; the network is %s", host, prefix.Masked())
		}
		if prefix.Addr().Is4In6() {
			return ipBlockPeer{}, fmt.Errorf("%s is an IPv4-mapped IPv6 CIDR; pass %s", host, netip.PrefixFrom(prefix.Addr().Unmap(), prefix.Bits()-96))
		}
	} else {
		addr, err := netip.ParseAddr(host)
		if err != nil {
			return ipBlockPeer{}, err
		}
		if addr.Zone() != "" {
			return ipBlockPeer{}, fmt.Errorf("%s has a zone, which an ipBlock cannot hold", host)
		}
		if addr.Is4In6() {
			return ipBlockPeer{}, fmt.Errorf("%s is an IPv4-mapped IPv6 address; pass %s", host, addr.Unmap())
		}
		prefix = netip.PrefixFrom(addr, addr.BitLen())
	}
	return ipBlockPeer{cidr: prefix.String(), port: port}, nil
}

// parsePort parses a decimal TCP port from 1 to 65535.
func parsePort(s string) (int32, error) {
	n, err := strconv.ParseUint(s, 10, 16)
	if err != nil || n == 0 {
		return 0, fmt.Errorf("port %q is not a number from 1 to 65535", s)
	}
	return int32(n), nil
}

// otlpEndpointPort returns the port of the OTLP/gRPC endpoint the exporter
// sends to. It follows the pinned otlptracegrpc exporter, which parses
// OTEL_EXPORTER_OTLP_ENDPOINT with net/url.Parse and, on an error, ignores
// it and sends to localhost:4317. Its target is the URL's host for http and
// https, and the whole text otherwise, thus collector.ns:4317 (scheme
// collector.ns) dials collector.ns:4317. gRPC resolves the dns and
// passthrough targets, such as dns:///collector.ns:4317, to the address in
// their path.
func otlpEndpointPort(endpoint string) (int32, error) {
	u, err := url.Parse(endpoint)
	if err != nil {
		return 0, fmt.Errorf("the trace exporter would ignore it and send to localhost:4317 (%w); add a scheme, e.g. http://%s", err, endpoint)
	}
	target := u.String()
	switch strings.ToLower(u.Scheme) {
	case "http", "https":
		target = u.Host
	case "":
		if u.Host != "" {
			target = path.Join(u.Host, u.Path)
		}
	case "dns", "passthrough":
		target = strings.TrimPrefix(u.Path, "/")
	case "unix", "unix-abstract":
		return 0, errors.New("a NetworkPolicy cannot admit a Unix socket path; pass a TCP endpoint such as http://otel-collector.observability:4317")
	}
	_, portText, err := net.SplitHostPort(target)
	if err != nil || portText == "" {
		return 0, errors.New("the policy opens the collector's port, thus the endpoint must name one, e.g. http://otel-collector.observability:4317")
	}
	return parsePort(portText)
}

// buildNetworkPolicy returns the NetworkPolicy of ate-env-api: ingress on
// the ports it serves, egress to what its flags make it call (MH-7 to
// MH-11, MH-17).
func buildNetworkPolicy(cfg manifestConfig) *networkingv1.NetworkPolicy {
	tcp, udp := corev1.ProtocolTCP, corev1.ProtocolUDP
	port := func(proto *corev1.Protocol, p intstr.IntOrString) networkingv1.NetworkPolicyPort {
		return networkingv1.NetworkPolicyPort{Protocol: proto, Port: &p}
	}
	substratePods := func(app string) []networkingv1.NetworkPolicyPeer {
		return []networkingv1.NetworkPolicyPeer{{
			NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{corev1.LabelMetadataName: substrateNamespace}},
			PodSelector:       &metav1.LabelSelector{MatchLabels: map[string]string{"app": app}},
		}}
	}

	apiRule := networkingv1.NetworkPolicyIngressRule{Ports: []networkingv1.NetworkPolicyPort{port(&tcp, intstr.FromInt32(cfg.apiPort))}}
	if len(cfg.networkPolicyIngressNamespaces) > 0 {
		apiRule.From = []networkingv1.NetworkPolicyPeer{{
			NamespaceSelector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{
				Key: corev1.LabelMetadataName, Operator: metav1.LabelSelectorOpIn, Values: cfg.networkPolicyIngressNamespaces,
			}}},
			PodSelector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{
				Key: substrateWorkerPoolLabel, Operator: metav1.LabelSelectorOpDoesNotExist,
			}}},
		}}
	}
	ingress := []networkingv1.NetworkPolicyIngressRule{apiRule}
	if cfg.metricsPort != 0 {
		ingress = append(ingress, networkingv1.NetworkPolicyIngressRule{
			Ports: []networkingv1.NetworkPolicyPort{port(&tcp, intstr.FromInt32(cfg.metricsPort))},
		})
	}

	egress := []networkingv1.NetworkPolicyEgressRule{
		{To: substratePods(ateAPIServerApp), Ports: []networkingv1.NetworkPolicyPort{port(&tcp, intstr.FromInt32(ateAPIServerPort))}},
		{To: substratePods(routerApp), Ports: []networkingv1.NetworkPolicyPort{
			port(&tcp, intstr.FromString(routerHTTPSPortName)),
			port(&tcp, intstr.FromString(routerConnectTLSPortName)),
		}},
		{Ports: []networkingv1.NetworkPolicyPort{port(&udp, intstr.FromInt32(dnsPort)), port(&tcp, intstr.FromInt32(dnsPort))}},
	}
	seenPeers := make(map[ipBlockPeer]bool, len(cfg.networkPolicyKubeAPI)+len(cfg.networkPolicyOIDCIssuer))
	appendIPBlockPeers := func(peers []ipBlockPeer) {
		for _, p := range peers {
			if seenPeers[p] {
				continue
			}
			seenPeers[p] = true
			egress = append(egress, networkingv1.NetworkPolicyEgressRule{
				To:    []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{CIDR: p.cidr}}},
				Ports: []networkingv1.NetworkPolicyPort{port(&tcp, intstr.FromInt32(p.port))},
			})
		}
	}
	appendIPBlockPeers(cfg.networkPolicyKubeAPI)
	appendIPBlockPeers(cfg.networkPolicyOIDCIssuer)
	if cfg.otlpPort != 0 {
		egress = append(egress, networkingv1.NetworkPolicyEgressRule{
			Ports: []networkingv1.NetworkPolicyPort{port(&tcp, intstr.FromInt32(cfg.otlpPort))},
		})
	}

	return &networkingv1.NetworkPolicy{
		TypeMeta:   metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "NetworkPolicy"},
		ObjectMeta: metav1.ObjectMeta{Name: apiName, Namespace: cfg.namespace, Labels: map[string]string{"app": apiName}},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"app": apiName}},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress},
			Ingress:     ingress,
			Egress:      egress,
		},
	}
}
