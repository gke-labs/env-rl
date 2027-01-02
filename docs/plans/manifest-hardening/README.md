# Plan: manifest hardening

Status: implemented. Written against `main` at `27f4031` and Substrate `v1.0.0`. The criteria are
rows `MH-1` to `MH-18` of [acceptance-criteria.md](./acceptance-criteria.md); `MH-1` to `MH-17` are
met (#130, #154, #166, #370, #387). Decisions `D1` to `D9` were written as proposals; the review
settled `D2`, `D6`, `D7` and the metrics ingress (resolved questions). Issues: #44 (threat model gap
7), #377.

## Goal

`ate-env manifest` renders pods that run with the least privilege their binaries need, and offers a
NetworkPolicy that admits only the flows its flags turn on.

- CUJ 1: As an operator, the pods the manifest runs should pass the Pod Security Standard
  `restricted`, so that a takeover of `ate-env-api` does not start as root with capabilities and a
  writable image.
- CUJ 2: As an operator on a cluster that enforces NetworkPolicy, I should be able to limit what
  reaches `ate-env-api` and what it reaches with one flag, so that I do not have to write a policy
  and keep it in step with the flags myself.
- CUJ 3: As an operator of a live deployment with my own changes to the Deployment, I should be able
  to adopt both and keep those changes.

## Background

[Threat model](../../security/threat-model.md) gap 7 reads: "The manifest ships no NetworkPolicy and
no `securityContext`." Boundary 1 repeats it for token theft on the network, and the server
telemetry row says that any pod that reaches the pod IP reads the metrics.

### What `ate-env manifest` renders today

- `ate-env manifest` prints the Namespace (labeled `ate.dev/api-access=true`), the WorkerPool or one
  per domain, the `ate-env-api` ServiceAccount, the environment store Role and RoleBinding with
  `--environment-metadata`, the Deployment and the Service, and a PodMonitoring with
  `--pod-monitoring` (`buildManifests`, `cmd/ate-env/manifest.go:1007-1027`).
- The `ate-env-api` pod sets no `securityContext` at the pod or the container level
  (`buildAPIDeployment`, `cmd/ate-env/manifest.go:1581-1621`). It has no Kubernetes API token unless
  `--environment-metadata` is set (`manifest.go:1461-1463`, `1598`).
- Its volumes are all projected or Secret volumes, mounted read-only: the ateapi token
  (`manifest.go:1478-1496`), the pod identity credential bundle and the servicedns trust bundle with
  router TLS on (`manifest.go:1497-1521`, `78-88`), and the caller token Secret
  (`manifest.go:1522-1537`).
- It listens on `--api-port` (default 7777, `manifest.go:734`), which the command does not validate,
  and, with `--metrics-port`, on a second port (`manifest.go:1558-1566`).
- It dials `api.ate-system.svc.cluster.local:443` and the router at
  `atenet-router.ate-system.svc.cluster.local:443` and `:8444` with router TLS, or `:80` and `:8081`
  without it (`internal/ate/client.go:73-85`). The manifest has no flag that changes these
  addresses. With `--enable-tracing` it exports traces to the endpoint that `--otlp-endpoint` sets
  (`manifest.go:1555-1557`, `1575-1577`).
- `/healthz` answers without a call to `ateapi` (`cmd/ate-env-api/main.go:383-385`), and the pod has
  no liveness probe.
- `ate-env manifest reporter` renders a Deployment with the `Recreate` strategy and no
  `securityContext` (`cmd/ate-env/reporter.go:252-389`). Its only writable path is the `--out-dir`
  emptyDir (`reporter.go:298-303`), where `internal/reporter/store.go:31-61` writes.
- `ate-env manifest collector` already runs hardened: `runAsNonRoot`, `RuntimeDefault` seccomp, a
  read-only root filesystem, no privilege escalation and `drop: [ALL]`
  (`cmd/ate-env/collector.go:289-345`), checked by `collector_test.go:190-203`.
- `ate-env manifest workerpool`, `template`, `access-policy` and `auth-secret` render no pod of
  ours. Substrate's `WorkerPoolPodTemplate` has metadata, scheduling, resource and ServiceAccount
  fields and no security context (`api/infra/k8s/ate/v1/workerpool_types.go:32-86`), so worker pods
  stay Substrate's.

### What the binaries need

- Images: `ko` builds the released `ate-env-api` image on its default base (`docs/release.md:149`;
  `.ko.yaml` overrides only the guest). That base, `cgr.dev/chainguard/static`, sets `USER 65532`.
  The release does not publish an `ate-env-reporter` image. Operators build it with `ko`, as
  `hack/ci/e2e.py` does, and pass it as `--image`.
- Writes: `cmd/ate-env-api` and `cmd/ate-env-reporter` write files only where a flag asks for it:
  the reporter's `DirStore` under `--out-dir`, and klog with `-log_dir` or `-log_file`, which the
  manifests do not set (`go list -deps` and a search for `os.Create`, `os.WriteFile`, `os.MkdirAll`
  and similar calls).
- Capabilities: none. Both serve on ports above 1024 by default and make outbound TCP calls only.
- Files: uid 65532 reads the projected token, the pod certificate, the trust bundle and the Secret
  today. D1 keeps that uid, so their modes and owners stay as they are.

### What Substrate already does with NetworkPolicy

- `ate-setup` installs `default-deny-ingress` in `ate-system` and admits `ate-api-server`'s 443 from
  namespaces labeled `ate.dev/api-access=true`, except pods labeled `ate.dev/worker-pool`
  (`manifests/ate-install/ate-system-networkpolicies.yaml` in Substrate `v1.0.0`). The manifest's
  Namespace carries the label (`cmd/ate-env/manifest.go:1235-1249`).
- The router admits its named ports `https` (container port 8443 behind Service port 443) and
  `connect-tls` (8444) from any source. Both router dataplanes use these names.
- `ate-api-server` serves 443 on an unnamed container port.
- Substrate's atecontroller adds one ingress policy per WorkerPool in our namespace,
  `substrate-<pool>`, that selects that pool's worker pods only.

A policy matches the pod port after Service DNAT. An egress rule to the router therefore names
`https` (8443), and 443 would match nothing.

## Design

### Security context

The `ate-env-api` and `ate-env-reporter` pods get the collector's context:

```yaml
securityContext: # pod
  runAsNonRoot: true
  seccompProfile:
    type: RuntimeDefault
containers:
  - securityContext:
      readOnlyRootFilesystem: true
      allowPrivilegeEscalation: false
      capabilities:
        drop: [ALL]
```

- It is on by default and has no flag to turn it off (D2). Every pod we render then meets PSS
  `restricted`: its volumes are projected, Secret, ConfigMap or emptyDir.
- The manifest does not label the namespace for Pod Security admission. The worker pods of the
  WorkerPool run in the same namespace, and they are Substrate's.
- An `--api-image` or reporter `--image` whose user is root or a user name fails at container create
  with the kubelet's `runAsNonRoot` error. The help text of both flags says so. This breaks an
  operator-built reporter image on a base that runs as root, so the upgrade docs name it.
- Ports below 1024 behave as they do today. The images already run as uid 65532, so the context
  changes nothing about which ports bind.
- A later volume keeps the rule: mounts are read-only, except the reporter's `--out-dir` emptyDir.
  EG-28 (`ate-env manifest --default-egress-policy-file`) mounts a ConfigMap read-only, so it fits
  this rule as it is. Whichever of the two lands second adds its case to the other's table test.

### NetworkPolicy

`--network-policy` (off by default) adds one NetworkPolicy, `ate-env-api`, that selects
`app=ate-env-api` with `policyTypes: [Ingress, Egress]` (D8). Each rule follows from flags the
manifest already has.

Ingress:

| Port                           | From                                                                       | When             |
| ------------------------------ | -------------------------------------------------------------------------- | ---------------- |
| `--api-port` (API, MCP, proxy) | any source, or pods without `ate.dev/worker-pool` in the listed namespaces | always           |
| `--metrics-port`               | any source                                                                 | `--metrics-port` |

Egress:

| To                                                  | Port                          | When                                     |
| --------------------------------------------------- | ----------------------------- | ---------------------------------------- |
| pods `app=ate-api-server` in namespace `ate-system` | TCP 443                       | always                                   |
| pods `app=atenet-router` in namespace `ate-system`  | TCP `https`, `connect-tls`    | always                                   |
| any destination                                     | UDP and TCP 53                | always                                   |
| each `--network-policy-kube-api` address            | TCP its port                  | `--environment-metadata`                 |
| any destination                                     | TCP port of `--otlp-endpoint` | `--enable-tracing` and `--otlp-endpoint` |

- `--network-policy-ingress-namespaces a,b` narrows the API port to pods in namespaces `a` and `b`,
  selected by `kubernetes.io/metadata.name`. The peer excludes pods labeled `ate.dev/worker-pool`,
  as Substrate's `ate-api-server` policy does, so listing the API's own namespace does not admit the
  worker pods (D9).
- Kubelet probes come from the node, and NetworkPolicy always admits node traffic to its pods.
  `kubectl port-forward` enters through the kubelet, so policies do not filter it either.
- DNS goes to any destination on port 53 (D5). This covers kube-dns, CoreDNS, Cloud DNS for GKE and
  NodeLocal DNSCache at link-local addresses without knowing which one the cluster runs.
- The Kubernetes API is not a pod, so a pod selector cannot name it. With `--environment-metadata`,
  `--network-policy` requires `--network-policy-kube-api` with the address and port of the
  `kubernetes` Service's endpoints (`kubectl get endpointslice kubernetes -n default`), for example
  `10.0.0.2:443`, `10.0.0.0/28:443` or `[fd00::1]:6443`. A bare IP becomes a `/32` or `/128`. The
  port differs between GKE (443) and Kind (6443). Without the flag the command fails and prints
  nothing (D7).
- The OTLP collector is named by a URL, and a policy cannot select by name. With `--network-policy`,
  `--otlp-endpoint` must name a port. The rule opens that port to any destination (D6). An endpoint
  on 443 thus opens 443 to every destination, and the help text says so.
- The manifest passes `--otlp-endpoint` as `OTEL_EXPORTER_OTLP_ENDPOINT`. The pinned exporter
  (`otlptracegrpc` `v1.47.0`) parses that variable with `net/url.Parse`. On a parse error it logs
  the error, ignores the variable and sends traces to `localhost:4317`. The exporter thus takes
  `http://collector.ns:4317`, `http://10.0.0.5:4317` and `collector.ns:4317`. Without a scheme,
  `net/url.Parse` reads the text before the first colon as a scheme, and a scheme must start with a
  letter. The exporter thus ignores `10.0.0.5:4317`, `[fd00::1]:4317` and `4collector.ns:4317`, a
  DNS name that starts with a digit. The rule follows the parser, not the address type. With
  `--network-policy`, such an endpoint fails the command with an error that names `--otlp-endpoint`,
  so the policy opens no port that the exporter does not use.
- `--network-policy` with `--api-router-tls=false` fails. Only test fakes serve the plaintext router
  ports, and they do not run in `ate-system`.
- `--network-policy-ingress-namespaces` and `--network-policy-kube-api` without `--network-policy`
  fail. `--network-policy-kube-api` without `--environment-metadata` fails too.
- A Gateway, Ingress or LoadBalancer in front of the API (for example for
  `--port-proxy-host-suffix`) reaches the pod from addresses outside the cluster. It needs the
  default ingress from any source; `--network-policy-ingress-namespaces` blocks it. The help text
  says so.
- With `--network-policy`, the command writes a note to stderr that the policy takes effect only
  where the network plugin enforces NetworkPolicy.

### A cluster that does not enforce NetworkPolicy

The API server accepts the object on any cluster. Without an enforcing plugin (GKE without Dataplane
V2 or network policy enforcement, many bare clusters) it has no effect at all: nothing is blocked
and nothing breaks. The manifest cannot detect this. One live GKE deployment runs on such a cluster
today (`LEGACY_DATAPATH`, network policy disabled), so Substrate's own `ate-system` policies are
inert there too. Turning enforcement on is a cluster operation: Dataplane V2 needs a new cluster,
and Calico enforcement recreates the node pools.

The Kind e2e (MH-13) checks enforcement with a negative probe. If Kind stops enforcing, the job
fails.

### Failure modes

- A wrong egress rule takes effect on the running pods at once. A pod that is already serving stays
  Ready, because `/healthz` does not call `ateapi`, and every call that needs Substrate fails. A pod
  that starts under the rule fails its startup atespace check and restarts. A rollout can thus
  succeed while traffic fails. After applying a policy, create and delete one environment (for
  example `ate-env create` and `ate-env delete`). Deleting the NetworkPolicy restores traffic.
- A wrong router rule fails each guest call, MCP call and port proxy request with `Unavailable`,
  while lifecycle calls work.
- A change of the Kubernetes API endpoint (a GKE control plane IP change, a move to Private Service
  Connect) breaks the environment store's calls until the operator renders the policy again.
- With one replica, the API Deployment's default rolling update (25% surge, 25% unavailable) starts
  the new pod before it removes the old one. A new pod that fails `runAsNonRoot` leaves the old one
  serving. The reporter uses `Recreate`, so a reporter pod that fails leaves no reporter running.

### Upgrade of a live deployment

`kubectl apply` with the client-side three-way merge removes each field that the last applied
configuration has and the new manifest lacks. Changes made with `kubectl edit` or `kubectl patch`
survive. On one live GKE deployment the last applied configuration
(`kubectl apply view-last-applied deploy/ate-env-api`) holds the operator's own changes: container
`resources`, `nodeSelector`, `tolerations` and four extra server flags. Applying a fresh
`ate-env manifest` over it drops all of them.

PR 2 adds a section on upgrades to the deployment docs in the top-level `README.md`, with two paths:

1. Regenerate with the current flags and keep the local changes as a kustomize patch on the output.
   This path also serves later manifest changes.
2. Add only the securityContext with `kubectl patch deployment ate-env-api --type=strategic`. This
   touches nothing else.

The NetworkPolicy is a new object, so `kubectl apply` of it alone changes no live field. Turning
`--network-policy` off later leaves the object in place, because `kubectl apply` prunes nothing
without `--prune`. The docs give `kubectl delete networkpolicy ate-env-api`.

### Security

The pull requests update these rows of the threat model:

- Known gaps 7: PR 2 closes the `securityContext` half. PR 3 closes the NetworkPolicy half "where
  the network plugin enforces it, and only with `--network-policy`".
- Boundary 1, token theft on the network: the Gap column names `--network-policy`, its default
  ingress from any source, and that actors reach the API through `atenet-egress` in `ate-system`
  when it is not narrowed.
- Server telemetry, the metrics listener: the metrics port stays open to any source.
- A new row on the policy's limits: DNS to any destination allows DNS tunneling, and the OTLP rule
  opens its port to every destination.
- System: the `ate-env manifest` bullet names the NetworkPolicy.

The fleet telemetry collector's NetworkPolicy gap stays open. It is a separate manifest.

## Out of scope

- A NetworkPolicy for `ate-env manifest reporter` and `collector`. They can follow the same shape.
  The reporter's would also need the metadata server and Google APIs.
- Worker pods and actors. Substrate owns the worker pod template, and actor capabilities already
  have `--add-capability` and their threat-model row.
- Restricting the metrics port to the scraper's namespace. Scrapers run in many places (GKE Managed
  Prometheus, a user's Prometheus), and the prometheus.io annotations invite any of them.
- Labeling the namespace for Pod Security admission, because of the worker pods.
- The `ip_unprivileged_port_start` sysctl and a range check of `--api-port`. Both are separate
  changes.
- Egress to anything no flag names, for example a sidecar that a mesh injects. An operator adds a
  second policy; policies are additive.

## Decisions

Proposed, to be decided in the review. The review settled `D2`, `D6` and `D7`:

- **D1:** Set `runAsNonRoot` and keep the image's uid. Leave `runAsUser` unset, so a root image
  fails loudly. The collector follows the same pattern.
- **D2:** The securityContext is always on, with no opt-out flag. An operator who needs another
  context patches the Deployment.
- **D3:** The NetworkPolicy is opt-in. On by default would break live deployments at upgrade time:
  the command fails with `--environment-metadata` and no `--network-policy-kube-api`, with
  `--api-router-tls=false`, and with an `--otlp-endpoint` that names no port or that `net/url.Parse`
  rejects. A deployment with a mesh sidecar, or with server flags that point `-ateapi` or `-atenet`
  elsewhere, loses egress that the policy does not name.
- **D4:** The API port admits any source unless `--network-policy-ingress-namespaces` narrows it.
- **D5:** DNS egress is port 53 to any destination. The rule matches the DNS pod port after Service
  DNAT, so it covers cluster DNS only when the DNS pods listen on 53. GKE `kube-dns` and Kind
  CoreDNS do, and some distributions use another pod port.
- **D6:** OTLP egress is the endpoint's port to any destination, and the endpoint must name a port.
- **D7:** The Kubernetes API endpoint is a flag the operator passes, required with
  `--environment-metadata`. This lets `--environment-metadata` deployments adopt `--network-policy`.
- **D8:** One policy for `ate-env-api`, named after it, with both policy types.
- **D9:** The namespace peer excludes pods labeled `ate.dev/worker-pool`.

## Testing

Unit tests in `cmd/ate-env/manifest_test.go` and `reporter_test.go` decode the rendered YAML and
check the fields, one table case per flag combination. The Kind E2E job (`hack/ci/e2e.py`) already
deploys `ate-env manifest` and `ate-env manifest reporter` and waits for their rollout. After PR 2
that rollout runs the hardened pods (MH-5). A server-side dry run of both Deployments into a fresh
namespace with the `restricted` labels and no worker pods checks their pod templates (MH-4).

PR 4 switches the e2e deploy to `--network-policy` with `--network-policy-ingress-namespaces` set to
a probe namespace that is not the API's (and `--network-policy-kube-api` read from
`endpointslice/kubernetes` because the Kind deploy also sets `--environment-metadata`). Unit tests
keep covering the manifest without a policy. The suites reach the API through
`kubectl port-forward`, which policies do not filter, so they exercise the egress rules only. Probe
pods check the ingress rule (MH-13), and a container in the API pod checks that egress outside the
rules times out (MH-16). Kind v0.24 and later enforce NetworkPolicy with kindnet. The Kind API
server runs on the node itself, so the Kubernetes API rule cannot be negatively checked there.
`MH-14` is a manual run on a GKE cluster with Dataplane V2 and `--environment-metadata`, recorded in
the pull request.

The help text is not a criterion. MH-15 checks that the stderr note is printed.

## Pull requests

One change per pull request:

1. This plan and the criteria.
2. The securityContext for `ate-env-api` and `ate-env-reporter`, the upgrade section of `README.md`,
   the base image line of `docs/release.md`, the e2e checks, and threat model gap 7 (first half).
   `MH-1` to `MH-5`. Depends on 1.
3. `--network-policy`, `--network-policy-ingress-namespaces` and `--network-policy-kube-api`, a
   NetworkPolicy section in `README.md`, and the threat model rows. `MH-6` to `MH-12` and `MH-15`.
   Depends on 2, because both edit the same threat model rows and `README.md` section.
4. The Kind e2e with `--network-policy` and the probe pods. `MH-13`, `MH-16`. Depends on 3.
5. The GKE run, recorded in the pull request that marks `MH-14`. Depends on 3.

None depends on EG-28.

## Resolved questions

The review answered the plan's open questions:

1. D7: keep `--network-policy-kube-api`, so that `--environment-metadata` deployments can adopt
   `--network-policy`.
2. D6: the OTLP port open to any destination, with the help text's warning about port 443, is
   enough. The policy takes no collector CIDR.
3. The metrics ingress stays open to any source, also with `--pod-monitoring`.
4. D2: the securityContext has no opt-out flag.
