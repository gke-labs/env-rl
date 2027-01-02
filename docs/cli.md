# CLI reference

The `ate-env` command line. [Get started](../README.md#get-started) builds it, and the
[deployment guide](./deployment.md) uses `ate-env manifest`.

File operations and remote command execution take the environment ID first, followed by the operation:

```bash
$ ate-env create dev1
$ ate-env dev1 shell 'uname -a'
$ ate-env dev1 attach
$ echo "hello world" | ate-env dev1 write /app/msg.txt
$ ate-env dev1 read /app/msg.txt
$ ate-env suspend dev1
$ ate-env delete dev1
```

`ate-env <id> attach [flags] [-- command...]` opens an interactive PTY session in the environment.
It requires a terminal on stdin (use `shell -i` for scripts) and a server whose `GetServerInfo`
lists `pty`. Without `--`, it runs `bash` when available and falls back to `sh`. Pass `--cwd` to
set the working directory, `--timeout` to set the process timeout (0 leaves the guest default, 1h),
and `-- command...` to run an explicit argument list without shell joining. It copies only `TERM`
(`xterm-256color` when unset or empty) from the local environment, forwards `SIGWINCH` resizes,
restores the terminal and sends `SIGHUP` to the remote process (waiting up to 5s) on `SIGINT`,
`SIGTERM` or `SIGHUP`, and exits with the process's exit code (or 128 plus the signal number).

Named snapshots save an environment's state and seed new environments or forks in the same atespace
(feature `snapshots` in `GetServerInfo`):

```bash
$ ate-env snapshot create snap1 --from dev1
$ ate-env snapshot create snap-ttl --from dev1 --ttl 24h --label run=r1   # needs snapshot_policy
$ ate-env snapshot get snap1
$ ate-env snapshot list
$ ate-env snapshot list --label-selector run=r1                        # needs snapshot_policy
$ ate-env snapshot ttl snap1 2h                                        # 0 clears; needs snapshot_policy
$ ate-env create dev2 --from-snapshot snap1
$ ate-env fork --from-snapshot snap1 --count 2 --prefix branch
$ ate-env fork dev1 --snapshot-id snap2 --count 2 --json
$ ate-env snapshot delete snap1   # once no clone still borrows snap1
```

`ate-env snapshot` shares `--api`, `--atespace`, and the auth and TLS flags across `create`, `get`,
`list`, `delete`, and `ttl`, and rejects an explicit empty `--atespace` before dialing.
`snapshot create`, `snapshot get`, and `snapshot ttl` accept `--json` for protobuf JSON output.
With feature `snapshot_policy` (`--environment-store=configmaps`), `snapshot create` accepts `--ttl`
(Go duration; `0` sets no deadline) and repeatable `--label key=value`, `snapshot list` accepts
repeatable `--label-selector key=value` (for both single-page and auto-paged reads), and
`snapshot ttl <id> <duration>` sets or clears (`0` or `0s`) a snapshot's deadline. `--label` and
`--label-selector` keep commas, empty values, and `=` inside values, and reject missing `=`, empty
keys, and duplicate keys before dialing. Unset policy flags and explicit zero `--ttl` or
`--snapshot-ttl` send no new wire fields (invalid `--snapshot-ttl 0` combinations stay rejected
before dialing). `snapshot list` hides internal `fork-*` tags unless `--include-internal` is set,
follows `next_page_token` across every page by default (1000 tags per page, including pages left
empty by filtering), and reads one page when
`--page-size` or `--page-token` is set (printing `next page token: <token>` in text mode when more
tags remain, or `next_page_token` in `--json`). `snapshot delete` accepts `--force` to skip the
borrower check, which makes any borrowing environment unrecoverable. Substrate golden tags and tags
outside `TAG_SCOPE_ATESPACE` stay refused even with `--force`.
`ate-env create <id> --from-snapshot` refuses `--template`, `--template-atespace`, `--rootfs-image`,
and an empty value before dialing. `ate-env fork` takes either `<id>` (with optional
`--snapshot-id`, and optional `--snapshot-ttl` when `--snapshot-id` is set) or `--from-snapshot`,
prints one copy ID per line by default, and prints one JSON
object with `ids` and `source_tag` under `--json`. With `--from-snapshot`, copies get the server
default egress policy or deny all egress, unlike `fork <id>`, which copies the source's egress
policy rules. A cut-off `--snapshot-id` create (like a cut-off `snapshot create`) returns an error
and leaves any stored tag in place.

Subcommand names (`create`, `get`, `image-status`, `placement-domains`, `warm-image`, `delete`,
`suspend`, `fork`, `snapshot`, `manifest`, `server-info`, `help`, `completion`) are reserved: `ate-env create` rejects them as environment IDs, because `ate-env <id> ...` cannot reach
such an environment.

`ate-env` provides help text:

```bash
$ ate-env --help
Manage environments on Agent Substrate.

Common environment commands:
  ate-env <id> read <path>       Print an environment file to stdout
  ate-env <id> write <path>      Write stdin to an environment file
  ate-env <id> shell <cmdline>   Run a shell command line in the environment
  ate-env <id> attach            Open an interactive terminal in the environment

Usage:
  ate-env [command]

Available Commands:
  completion        Generate the autocompletion script for the specified shell
  create            Create and start an environment
  delete            Delete an environment
  fork              Copy an environment or snapshot, printing one copy id per line
  get               Show an environment: template, status, node and worker selector
  help              Help about any command
  image-status      Show the template derived for a rootfs image and whether its golden snapshot is ready
  manifest          Generate Kubernetes manifests to deploy the system
  placement-domains List the worker pools a worker selector can address: labels, nodes, slots per node
  server-info       Show the ate-env-api server's version and features
  snapshot          Create, inspect, list and delete named snapshots
  suspend           Suspend an environment
  warm-image        Put an image's layers and golden snapshot on every node of a worker pool before a run

Flags:
  -h, --help      help for ate-env
  -v, --version   version for ate-env

Use "ate-env [command] --help" for more information about a command.

$ ate-env manifest --help
Manifest generates Kubernetes manifests for everything environments need on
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
ate-env manifest workerpool

Usage:
  ate-env manifest [flags]
  ate-env manifest [command]

Available Commands:
  access-policy          Generate the Substrate access policy that lets ate-env-api manage environments
  auth-secret            Generate the Secret with the bearer token ate-env-api requires from callers
  collector              Generate the manifests of the fleet telemetry collector
  port-capability-secret Generate the Secret with the keys of ate-env-api's v2 port capabilities
  reporter               Generate the manifests of ate-env-reporter, the fleet inventory reporter
  template               Generate Substrate ActorTemplate manifest
  workerpool             Generate Substrate WorkerPool manifest(s)

Flags:
      --api-allowed-hosts strings                   extra host names that HTTP clients may use to reach ate-env-api, e.g. an internal load balancer name (a leading *. allows the names below it); the Service's in-cluster names, in the cluster's own DNS domain, IP addresses and localhost are always allowed
      --api-authz-policy-file string                local YAML or JSON file with the per-caller authorization policy of ate-env-api (bindings of members to atespaces). The manifest checks it as ate-env-api does at start, carries it in the ConfigMap ate-env-api-authz-policy, mounts it read-only as a directory without subPath, and passes -authz-policy-file. It adds no pod annotation: ate-env-api reloads the file when the kubelet updates the ConfigMap. A file that ate-env-api would refuse, or one larger than a ConfigMap holds (1 MiB), is an error. A file larger than about 256 KiB needs 'kubectl apply --server-side', because client-side apply copies the ConfigMap into an annotation limited to 256 KiB. When binding other atespaces, also widen --list-environments-atespaces and --port-proxy-atespaces. Turning it off later leaves the object: kubectl -n <namespace> delete configmap ate-env-api-authz-policy. Limits: docs/security/threat-model.md
      --api-client-ca string                        trust bundle for the client certificates of ate-env-api's callers: podidentity projects the podidentity.podcert.ate.dev/identity ClusterTrustBundle and passes it to -tls-client-ca-file, so a caller pod that presents its pod identity certificate authenticates as mtls:<its SPIFFE ID>. Needs --api-tls podcert or secret and --api-authz-policy-file. Omit it (the default) to leave mTLS off
      --api-derived-templates-per-atespace int      render ate-env-api's --derived-templates-per-atespace: soft limit on derived ActorTemplates (without delete_time) per atespace before CreateEnvironment, EnsureImageTemplate or WarmImage refuses to create a new one with ResourceExhausted (no ate-env-start-failure trailer). Unset or 0 renders nothing, which leaves the server's default: no limit. Limits: docs/security/threat-model.md
      --api-image string                            digest-pinned ate-env-api image for the API service; it must run as a numeric non-root uid, or the pod fails at container create (runAsNonRoot) (required: this ate-env was built from source; release binaries default to the image published with the release, see docs/release.md)
      --api-oidc-config-file string                 local YAML file of OIDC providers for ate-env-api (jwtProviders: name, issuer, audiences, certificateAuthorityFile, discoveryTokenFile). The manifest checks it as ate-env-api does at start, fetches no discovery document, carries it in the ConfigMap ate-env-api-oidc-config, mounts it read-only, passes -oidc-config-file, and puts its SHA-256 in the pod annotation ate-env.dev/oidc-config-sha256, because ate-env-api reads the file once at start: a changed file restarts the pods. A provider whose discoveryTokenFile is /var/run/secrets/ate-env-oidc/token also gets a projected ServiceAccount token there, the namespace's kube-root-ca.crt at /var/run/secrets/ate-env-oidc/ca.crt, and a ClusterRoleBinding of system:service-account-issuer-discovery to the ate-env-api ServiceAccount, for an issuer that the cluster's API server serves; such a provider must name both files. Needs --api-authz-policy-file, and refuses --insecure-no-auth. With --network-policy, cluster-issuer providers need --network-policy-kube-api and external providers need --network-policy-oidc-issuer. Turning it off later leaves the objects: kubectl -n <namespace> delete configmap ate-env-api-oidc-config, and kubectl delete clusterrolebinding <namespace>:ate-env-api-issuer-discovery
      --api-port int32                              port the ate-env-api service listens on (default 7777)
      --api-port-capability-secret string           Kubernetes Secret in --namespace whose key 'keys.yaml' holds the keys that sign and verify v2 port capabilities. The manifest mounts that key read-only as a directory without subPath, so a rotation of the Secret reaches the pod, and passes -port-capability-key-file. Create the Secret with 'ate-env manifest port-capability-secret' before the deploy: the pod does not start without it. Refuses --insecure-no-auth. Omit it (the default) to deploy without v2 port capabilities
      --api-replicas int32                          number of API service replicas (default 1)
      --api-router-tls                              mount the pod identity certificate and the servicedns trust bundle into ate-env-api and dial the atenet router's TLS listeners, the only ones Substrate serves since v0.6.0; the API's SPIFFE ID must then be in the router's --ingress-allowed-spiffe-ids. It also passes -ateapi-ca-file with that bundle, so ate-env-api verifies the control plane's certificate. Off, the API dials the plaintext addresses, which only the test fakes serve, and does not verify the control plane's certificate (default true)
      --api-template-gc-dry-run                     render ate-env-api's --template-gc-dry-run: log and count each derived ActorTemplate the sweep would delete, clear its marks, and delete no template and no record. Needs --api-template-gc-idle
      --api-template-gc-failed-idle duration        render ate-env-api's --template-gc-failed-idle: idle threshold for failed and stuck derived ActorTemplates (at least 20m). Needs --api-template-gc-idle. Unset leaves the server's default, 1h (default 1h0m0s)
      --api-template-gc-idle duration               render ate-env-api's --template-gc-idle: delete unused derived ActorTemplates whose effective last use is older than this duration (at least 1h). Needs --environment-metadata and adds no Kubernetes Role verb. The Substrate token needs global ListActorTemplates and ListTags permissions (global viewer) and DeleteActorTemplate in each swept atespace (atespace editor). Unset or 0 renders nothing, which leaves the sweep off. Limits: docs/security/threat-model.md
      --api-tls string                              where ate-env-api's serving certificate comes from: podcert (the default) projects a servicedns.podcert.ate.dev/identity certificate for <service>.<namespace>.svc (needs --api-router-tls), secret mounts the kubernetes.io/tls Secret of --api-tls-secret (cert-manager writes one), and off serves plaintext and passes -insecure-plaintext. With podcert or secret, clients must dial TLS and the readiness probe uses HTTPS (default "podcert")
      --api-tls-secret string                       kubernetes.io/tls Secret in --namespace whose tls.crt and tls.key ate-env-api serves with --api-tls=secret; ate-env-api reloads them when the kubelet updates the mounted files
      --ateom-image string                          alias for --worker-image, kept from before Substrate renamed ateom to ateworker
      --auth-token-secret string                    Kubernetes Secret (key 'token') mounted into ate-env-api; its value is the bearer token ate-env-api requires from callers. Create it with 'ate-env manifest auth-secret' (default "ate-env-api-token")
      --auth-tokens-secret string                   Kubernetes Secret in --namespace whose key 'tokens' holds ate-env-api's named tokens, one '<name>: <token>' line per caller, each authenticating as token:<name>. The manifest mounts that key read-only as a directory, so an update to the Secret reaches the pod, and passes -auth-tokens-file. Works next to --auth-token-secret, and refuses --insecure-no-auth. Omit it (the default) to deploy without named tokens
      --default-egress-policy-file string           local file with the default egress policy of ate-env-api, as the protobuf JSON of an EgressPolicy: the policy of each environment created without egress_policy. The manifest carries the file in a ConfigMap, mounts it into ate-env-api and passes it as --default-egress-policy-file; a changed file restarts the Deployment when the manifest is applied. A file that ate-env-api would refuse, or one larger than a ConfigMap holds (1 MiB), is an error. A file larger than about 256 KiB needs 'kubectl apply --server-side', because client-side apply copies the ConfigMap into an annotation limited to 256 KiB. The policy applies to every such environment in every atespace, and the code in an environment can send data to each host the policy allows: name the hosts tasks install from, and avoid *. Limits: docs/security/threat-model.md
      --domains int                                 number of placement-domain WorkerPools to render instead of one shared pool (ate-env/domain=d0..d<n-1>, each with --replicas workers and matching spec.template.nodeSelector)
      --egress-policy-cache-ttl duration            render ate-env-api's --egress-policy-cache-ttl: the TTL of the egress gateway's policy cache (Substrate's --egress-policy-cache-ttl), which the wait of SetEnvironmentEgressPolicy uses. Unset leaves the server's default, 10s, Substrate's default
      --enable-tracing                              run ate-env-api with --enable-tracing, exporting OpenTelemetry traces over OTLP/gRPC
      --environment-metadata                        let ate-env-api keep environment and snapshot labels, deadlines, and snapshot deletion records, which Substrate has no field for, in ConfigMaps in its namespace (--environment-store=configmaps; also turns on snapshot_policy, deferred DeleteSnapshot, and automatic cleanup of ephemeral fork-* tags). This gives ate-env-api what it does not have by default: the Kubernetes API token in its pod, and a Role to list, watch, create, update and delete the ConfigMaps of the namespace. Limits: docs/security/threat-model.md
  -h, --help                                        help for manifest
      --insecure-no-auth                            deploy ate-env-api without a caller token, and pass it -insecure-no-auth: anyone who can reach its Service can create environments, run commands in them and reach their ports
      --list-environments-atespaces string          comma-separated atespaces whose environments ate-env-api's ListEnvironments returns, or * for any (defaults to ate-env)
      --max-snapshots-per-atespace int              render ate-env-api's -max-snapshots-per-atespace: soft limit on non-golden Substrate tags per atespace before CreateSnapshot or a tag-creating ForkEnvironment refuses with ResourceExhausted (ForkEnvironment with source_snapshot is not blocked). Works with or without --environment-metadata. Unset or 0 renders nothing, which leaves the server's default: no limit. Limits: docs/security/threat-model.md
      --metrics-port int32                          port ate-env-api serves Prometheus metrics on (--metrics-listen-addr), exposed on the container and the Service as "metrics" with prometheus.io scrape annotations; 0 leaves metrics off. The metrics listener has no authentication and no Host check
      --namespace string                            Kubernetes namespace to deploy into (default "ate-env")
      --network-policy                              add a NetworkPolicy, ate-env-api, that admits only what the other flags turn on: TCP to the API port from any source (see --network-policy-ingress-namespaces) and to --metrics-port from any source, and egress to ate-api-server's 443 and the atenet router's https and connect-tls ports in ate-system, DNS on port 53 to any destination, the Kubernetes API (--network-policy-kube-api) with --environment-metadata or a cluster-issuer OIDC provider, external OIDC issuers (--network-policy-oidc-issuer) with an external provider in --api-oidc-config-file, and the --otlp-endpoint port to any destination with --enable-tracing; an endpoint on 443 thus opens 443 to every destination. A policy matches the pod port after Service DNAT, so the collector's Service port must equal its pod port. It needs --api-router-tls, and an --otlp-endpoint that names a port and that net/url.Parse accepts. It takes effect only where the network plugin enforces NetworkPolicy. Turning it off later leaves the object: kubectl -n <namespace> delete networkpolicy ate-env-api
      --network-policy-ingress-namespaces strings   with --network-policy, admit the API port only from pods in these namespaces (comma-separated or repeated) that are not worker pods (label ate.dev/worker-pool); this blocks a Gateway, Ingress or LoadBalancer in front of the API, which reaches the pod from outside the cluster
      --network-policy-kube-api strings             with --network-policy and --environment-metadata or a cluster-issuer provider in --api-oidc-config-file, required: an address of the Kubernetes API endpoints (kubectl get endpointslice kubernetes -n default) as IP:port, CIDR:port, [IPv6]:port or [IPv6 CIDR]:port, e.g. 10.0.0.2:443 on GKE or 172.18.0.2:6443 on Kind (comma-separated or repeated). Render the policy again when the endpoints change
      --network-policy-oidc-issuer strings          with --network-policy and an external provider in --api-oidc-config-file, required: an address of each OIDC issuer and jwks_uri endpoint as IP:port, CIDR:port, [IPv6]:port or [IPv6 CIDR]:port, e.g. 203.0.113.10:443 (comma-separated or repeated). Render the policy again when the endpoints change
      --node-selector strings                       node label a worker pod's node must carry (spec.template.nodeSelector), key=value; repeat the flag or separate with commas
      --otlp-endpoint string                        OTLP/gRPC collector endpoint for ate-env-api's traces, set as OTEL_EXPORTER_OTLP_ENDPOINT, e.g. http://otel-collector.observability:4317
      --otlp-insecure                               set OTEL_EXPORTER_OTLP_INSECURE=true: talk to the collector in plaintext
      --pod-monitoring                              add a PodMonitoring (monitoring.googleapis.com/v1) that has Google Cloud Managed Service for Prometheus scrape the metrics port every 5s; needs --metrics-port and Managed Prometheus on the cluster. The pod keeps its prometheus.io annotations, so a cluster that also runs an annotation-based scraper scrapes the port twice
      --port-proxy-atespaces string                 comma-separated atespaces whose environments ate-env-api's port proxy forwards to, or * for any (defaults to ate-env)
      --port-proxy-host-suffix string               domain of two labels or more that turns on the hostname form of ate-env-api's port proxy: <port>-<id>.<domain> and <port>-<id>.<atespace>.<domain> reach an environment port; the manifest renders no Ingress, DNS record or certificate for it (off when empty)
      --reactive-wake                               render ate-env-api's -reactive-wake: skip the wake probe before most guest calls to an environment that ate-env-api has cached as awake. After a suspend outside that ate-env-api replica, the first SignalProcess, or StartProcess to an older guest (except pre-guest AssignWorker prerequisite errors, which wake and retry), returns Unavailable. Unset leaves the choice to the server: ATE_ENV_REACTIVE_WAKE when set, else false. Limits: docs/security/threat-model.md
      --replicas int32                              number of pre-warmed worker pods (per domain pool when --domains is set) (default 5)
      --router-pool-size int                        render ate-env-api's -router-pool-size: the number of gRPC connections it keeps to the atenet router and shares between guest calls; 0 opens one connection per guest call. Unset leaves the choice to the server: ATE_ENV_ROUTER_POOL_SIZE when set, else 4
      --template string                             ActorTemplate name (default "default-template")
      --wake-no-capacity-grace duration             render ate-env-api's -wake-no-capacity-grace: fail a guest call with ResourceExhausted (trailer ate-env-start-failure: no-capacity) once the router has said for this long that no worker has room for the environment, instead of waiting the whole wake budget. Set it on a pool where a full pool is a normal state, for example one actor per worker, and keep it shorter than the wake budget. Unset or 0 renders nothing, which leaves the server's default: keep waiting
      --worker-image string                         digest-pinned worker image for the worker pool, e.g. ateworker-gvisor built from the Substrate repo
      --workerpool string                           WorkerPool name (defaults to <template>-workerpool)

Use "ate-env manifest [command] --help" for more information about a command.
```
