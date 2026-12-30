# Reaching a service inside an environment

A daemon that listens on a port inside an environment, such as one a runtime layer starts next to
the guest ([docs/rootfs-images/RUNTIMES.md](./rootfs-images/RUNTIMES.md)), is reachable through
the API's listener. A plain HTTP request that carries `X-Env-Id` and `X-Env-Port` (and
`X-Env-Atespace` outside `ate-env`) is forwarded through the Substrate router to that port, whatever
its path; the API strips the three headers. The router accepts the tunnel and resumes a suspended
environment for the request, which it holds while the environment wakes, up to about 10 s in
Substrate v0.6.0 (its `--parked-request-budget`, 5 s by default, plus 5 s). A longer wake, usually
only the first wake of an environment on a new image (15 to 31 s measured; a resume after a suspend
takes 1 to 2 s), gets 503 with `Retry-After: 1` and `X-Env-State: RESUMING` or `SUSPENDED`, and the
wake goes on: the client must retry, or wait for a health check before other requests.
`--wake-budget` bounds guest gRPC calls, and the port proxy only when the router refuses the tunnel
itself, for example when it is overloaded. For the router's errors, the proxy reads the
environment's state: a crashed environment gets 410 Gone with `X-Env-State: CRASHED`, after the
router's 5 s hold; one that is being deleted gets 404 with `X-Env-State: DELETING`; one that is
deleted gets 404. A client stops on 410, because only a new environment helps. The daemon's own
answers, its 503, 404 and 504 included, pass unchanged.

A caller that cannot retry the 503 asks the proxy to wait instead, with `X-Env-Wake-Wait: <seconds>`
on the request (each form): a whole number of seconds in decimal, such as `30`; `0` asks for no
wait, and any other syntax, or a repeated header, gets 400. The proxy then wakes the environment
before it forwards anything, with the wait that guest gRPC calls use, and forwards the request once
when the guest answers, so the daemon never gets a request or a body twice. The wait lasts at most
the header's value or `--port-proxy-wake-wait-cap` (default 1m), whichever is less; a larger value
is cut to the cap. A wake that takes longer gets the same 503 with `Retry-After: 1`, thus a client
that also retries still works. A crashed or deleting environment ends the wait at once with the 410
or 404 above. The proxy strips the header. A request with it costs one guest round trip also when
the environment runs, so send it only where a wake is possible. Over HTTP/1.x the proxy notices a
caller that leaves during the wait only when the request has no body or a body of a known length up
to 64 KiB, which it reads into memory first; behind a longer or chunked body the wait runs to its
end. HTTP/2 has no such limit.

```bash
curl --cacert ca.pem --resolve ate-env-api.ate-env.svc:7777:127.0.0.1 \
     -H 'X-Env-Id: dev1' -H 'X-Env-Port: 6000' \
     -H "X-Env-Authorization: Bearer $SUBSTRATE_ENV_AUTH_TOKEN" https://ate-env-api.ate-env.svc:7777/health
```

Clients that cannot set headers, such as WebSocket clients and browsers, put the target in the path
instead: `/v1alpha/envs/{id}/ports/{port}/...`, or `/v1alpha/atespaces/{atespace}/envs/{id}/ports/{port}/...`
outside `ate-env`. The API strips that prefix and forwards the rest, so a client given
`https://ate-env-api.ate-env.svc:7777/v1alpha/envs/dev1/ports/6000` as its base URL works unchanged. WebSocket upgrades pass
through each form; gRPC to the daemon is not supported yet.

```bash
curl --cacert ca.pem --resolve ate-env-api.ate-env.svc:7777:127.0.0.1 \
     -H "Authorization: Bearer $SUBSTRATE_ENV_AUTH_TOKEN" https://ate-env-api.ate-env.svc:7777/v1alpha/envs/dev1/ports/6000/health
```

The path form reaches the daemon exactly as sent: a path without the trailing slash is the daemon's
root, and `//` or `..` after the prefix are not cleaned or redirected.

**Hostname form.** A client that needs a plain URL for a port, with no header and no path prefix,
uses a name of the port instead. The form is off by default. With `--port-proxy-host-suffix <domain>`
(`ate-env manifest --port-proxy-host-suffix`), a request whose `Host` is `<port>-<id>.<domain>`
goes to that port of that environment in `ate-env`, and `<port>-<id>.<atespace>.<domain>` to the
environment in another atespace. The API forwards the whole path and the query as sent. The port
is the part before the first `-`, thus an id can hold `-`. The `Host` is read without its port and
without regard to case. This is the shape of E2B's sandbox hosts.

With `--api-tls=off` (or a TLS proxy in front), over the port-forward:

```bash
curl -H "Authorization: Bearer $SUBSTRATE_ENV_AUTH_TOKEN" -H 'Host: 6000-dev1.ports.example' localhost:7777/health
```

The caller checks are those of the path form: the token or, on a WebSocket handshake, a port
capability; the atespaces of `--port-proxy-atespaces`; and the browser check below. The form adds
no public URL: with `--auth-token-file`, a request without a credential gets 401. With
`--insecure-no-auth` a name is as open as the listener is, like the other forms.

The operator provides the rest, in front of `ate-env-api`; `ate-env manifest` renders no Ingress,
DNS record or certificate:

- Wildcard DNS for `*.<domain>`, and for `*.<atespace>.<domain>` for each atespace that a name
  carries, and TLS certificates for the same wildcards, in the front or in `--tls-cert-file`. A
  wildcard covers one label.
- A front that passes `Host` unchanged. The API reads `Host` only, never `X-Forwarded-Host`.
- A domain that serves nothing else. The domain and each name below it answer for environment
  ports only: another name there gets 400, also a name of the API and also a gRPC call. Reach the
  API by a name outside the domain. `ate-env-api` does not start when the suffix covers
  `localhost`, a name of its Service or a name in `--allowed-hosts`; it cannot see a name that
  only a front proxy or a gRPC client uses.

A request under the domain takes this form only. One that also carries `X-Env-Id`,
`X-Env-Atespace` or `X-Env-Port` gets 400, and its path is the daemon's, also a path of the path
form's shape. The first label of the name is a DNS label of at most 63 bytes, thus an id of more
than 57 characters cannot be named with a port of five figures; the other forms reach it.

**Who can use it.** The forwarding reaches environments only in the atespaces
`--port-proxy-atespaces` names (default `ate-env`); a request for another atespace gets 403. With
`--authz-policy-file`, the caller's principal must also be bound to the target's atespace, checked
after caller authentication and before `--port-proxy-atespaces` and any wake or dial (with
`anonymous` when no authenticator is set). Substrate actors carry no label that marks the ones
ate-env created, thus inside those atespaces it reaches any TCP port of any actor, and a dedicated
atespace for ate-env is the boundary. Without an authenticator (`ate-env manifest
--insecure-no-auth`), whoever can reach the API's listener can reach those ports. With
`--authz-policy-file`, such a caller is `anonymous` and needs a binding. The guest API already
reaches each actor that runs the guest; the forwarding extends that reach to every port. Keep the
listener inside the cluster (the manifest's Service is `ClusterIP`), restrict it with a
NetworkPolicy where other workloads share the cluster, and make each daemon check its own
credential.

With `--auth-token-file`, each forwarded request, in each form, must carry the API's token, in
`X-Env-Authorization: Bearer <token>` or in `Authorization: Bearer <token>`; the API answers 401
otherwise. The token does not reach the daemon: the API strips `X-Env-Authorization`, and strips
`Authorization` when it carried the token. A request whose forwarded `Authorization` is the token, as
`Bearer <token>` or bare, next to `X-Env-Authorization` or a client certificate, gets 401. With `--oidc-config-file`, so does a
forwarded `Authorization` with a JWT whose `iss` and `aud` match a provider, read without a signature check, so an
environment never receives an `ate-env-api` ID token. Send the token in `X-Env-Authorization` when the daemon
needs its own `Authorization`, such as an OpenAI-compatible server. A browser cannot add either
header to a page load or a WebSocket handshake, thus with the token on, the path form and the
hostname form serve scripted clients only.

A WebSocket client that cannot set headers sends a port capability instead of the token:
`ate-env-capability:<capability>@` in the user info of the URL, which the client sends as
`Authorization: Basic`. The capability is `v1.<expiry>.<mac>`, where
`mac` is the hex HMAC-SHA256, keyed with the API's token, of
`"ate-env port capability v1\n<atespace>\n<id>\n<port>\n<expiry>"` and `expiry` is in Unix
seconds, at most seven days ahead. It opens only WebSocket handshakes (a `GET` with
`Connection: Upgrade` and exactly one `Upgrade` field whose whole value is `websocket`), only to
that environment port, until it expires; a
URL that lands in a log never shows the token. The capability must be the request's only
`Authorization` credential: a second `Authorization` field or a comma-separated value next to it
gets 400. The API never forwards a capability, also when it does not check it. Capabilities signed
with a token stop working when the token rotates. With `--authz-policy-file`, each `v1` capability use is
authorized as `token:static` against the target's atespace, so removing `token:static` from that
atespace's bindings also revokes capabilities for that atespace on new handshakes (already-open
WebSockets stay open until they end). Without a policy, a token rotation is the only way to revoke a
leaked capability before it expires. The capability names an atespace, an id and a port, not one
environment instance: when the caller deletes the environment and creates a new one with the same
id, the capability opens the new environment too, until it expires. Give a capability the shortest
expiry the client needs, and do not reuse an environment id while a capability for it can still be
valid.

With `--port-capability-key-file`, the proxy also accepts a `v2` capability, which a caller gets
from the `MintPortCapability` RPC for one environment port (see [api.md](./api.md)),
`v2.<expiry>.<key id>.<principal>.<mac>`, where `principal` is the principal in unpadded base64url
and `mac` is the hex HMAC-SHA256, keyed with the key of `key id`, of
`"ate-env port capability v2\n<key id>\n<principal>\n<atespace>\n<id>\n<port>\n<expiry>\n<token binding>"`.
The token binding is the hex SHA-256 of the bearer token that authenticated the mint call of a
`token:static` or `token:<name>` principal,
and empty for `mtls:` and `oidc:`. The proxy authenticates the capability as its principal while
the server could still authenticate that principal, and with `--authz-policy-file` authorizes that
principal on each use. A rotation or removal of its token revokes a `token:` capability, and a
removed key or binding revokes any, on the next handshake. The principal travels in clear in the URL. The rules of the
handshake, the single credential and the client certificate are the same as for `v1`. The Go
`Client.MintPortCapability` and the Python `Client.mint_port_capability` and
`Env.mint_port_capability` call the RPC.

**Browsers.** The path form refuses a state-changing request or a WebSocket handshake that a browser
sends from a page of another origin, so a web page cannot drive a daemon through a `kubectl
port-forward`. A page served by the forwarded daemon itself is same-origin and passes. All daemons
behind one listener share that origin, thus a page from one daemon can call another.
`--port-proxy-trusted-origins` adds origins, such as a UI on its own host. The header form needs no
check: a browser sends custom headers to another origin only after a CORS preflight, which the API
never approves.

In the hostname form each environment port is an origin of its own, and the same check applies:
a page of one environment port cannot send a state-changing request or open a WebSocket to the
name of another port, and no page there is same-origin with the API. The API accepts no cookie,
thus a browser holds no credential that it sends by itself, except a port capability that it
keeps from a URL, which opens only a WebSocket handshake from the port's own origin or a trusted
one. The ports under one domain are still the same site. A daemon or a page in one environment can
set a cookie for the whole domain (`Domain=<domain>`), and the browser then sends it to each other
environment port and to each other host under the same registrable domain. The API does not stop
that. Give the suffix a registrable domain of its own, apart from the sites of the operator, and
do not let a daemon trust a cookie alone.

**DNS rebinding.** A page on an attacker's name can make that name resolve to the listener, for
example to a `kubectl port-forward` on 127.0.0.1, and then read the answers as its own origin. The
listener refuses that: a request whose `Host` is not an IP address, `localhost`, a name under
`.localhost`, a name of the API Service or a name in `--allowed-hosts` gets 403. The check covers
each HTTP route, the MCP endpoint and each form of the port proxy, over HTTP/1.x and HTTP/2 alike,
thus also behind a front proxy that speaks h2c to the listener. Only gRPC is not checked: HTTP/2
requests with an `application/grpc` content type, which gRPC clients send to many different
authorities. The check is a browser defense, not authentication: a client that sets its own `Host`
passes, and the bearer token is the control for such callers, gRPC included.

With `--port-proxy-host-suffix`, a name under the suffix passes the check only when it names an
environment port, and only on the port proxy: `/healthz`, MCP and gRPC do not answer for it. The
defense then rests on the same condition as a name in `--allowed-hosts`: the operator controls
the domain, thus a page cannot make a name under it resolve to the listener. Do not set a suffix
under a domain that another party controls. A suffix of one label, such as `com`, is refused at
start: each `<port>-<id>.com` name would pass the check. No list of public suffixes is read, thus
`co.uk` is not refused.

The API Service's names are `ate-env-api`, `ate-env-api.<namespace>`, `ate-env-api.<namespace>.svc`
and `ate-env-api.<namespace>.svc.<cluster domain>`. `ate-env-api` derives them itself from
`--service-name`, with the namespace and the cluster's own DNS domain from the pod's
`/etc/resolv.conf` (else the namespace from `POD_NAMESPACE`), thus an upgrade that changes only the
image keeps them. Add other names, such as an internal load balancer, with `--api-allowed-hosts` on
`ate-env manifest`.

| Flag | Default | Effect |
|---|---|---|
| `--tls-cert-file` | none | PEM certificate chain that the `--listen` listener presents. With `--tls-key-file`, gRPC, MCP, the port proxy and `/healthz` are served over TLS 1.2 or later, with ALPN `h2` and `http/1.1`, and a plaintext request fails. One of the two flags alone, or files that are missing, do not parse or do not match, end the process before it listens. Each handshake checks both files and parses them again after a change, so a rotation needs no restart. A change that does not load keeps the last good certificate and is logged. An expired or not yet valid certificate loads with a warning in the log, and a served certificate that expires while the server runs logs the warning once. A client has 10 s to finish the TLS handshake and the headers of each HTTP/1.1 request, with TLS and in plaintext. One certificate, without SNI selection. Empty serves plaintext, only on a loopback `--listen` address unless `--insecure-plaintext` is set: elsewhere the process ends before it listens. `ate-env manifest --api-tls` sets it. |
| `--tls-key-file` | none | PEM private key of `--tls-cert-file`. It can be the same file when that file holds both, as a podcert credential bundle does. |
| `--insecure-plaintext` | `false` | Serve plaintext on a non-loopback address on purpose. Without this flag and without `--tls-cert-file`, such an address ends the process before it listens, with an error that names both flags. An error with `--tls-cert-file`. |
| `--tls-client-ca-file` | none | PEM trust bundle for client certificates. It turns on the mTLS authenticator and needs `--tls-cert-file`. The listener requests a client certificate. A client may send none and go on to the token, and a certificate that does not chain to the bundle, is expired, or lacks the `clientAuth` EKU fails the handshake. A certificate with exactly one URI SAN, a valid SPIFFE ID (`spiffe://`, a trust domain of 1 to 255 bytes using `a-z`, `0-9`, `.`, `-` and `_` with no port or user info, a non-empty path whose segments use ASCII letters, digits, `.`, `-` and `_` and are neither `.` nor `..`, no query or fragment, and at most 2,048 bytes), authenticates gRPC, MCP and the port proxy as `mtls:<that URI>`. Another certificate gets `Unauthenticated` or 401, and the server logs why with the peer address, at most once per second per reason. A request with a certificate must carry no other API credential (`Authorization` on gRPC and MCP, `X-Env-Authorization` or a port capability on the port proxy), and on the port proxy its `Authorization` belongs to the daemon. Each CA in the bundle can sign each SPIFFE ID: use one bundle per trust domain. Each handshake (including resumed sessions) checks the file and parses it again after a change. A change that does not parse completely (including an incomplete, corrupt or non-certificate PEM block) or a removed file keeps the last good bundle and is logged. Verification runs only at a TLS handshake, with no revocation check (no CRL, no OCSP). Replacing the file revokes a CA for new handshakes only: an open connection, including a port-proxy WebSocket, keeps its principal until it closes, even after its certificate expires or the bundle drops its CA. It needs `--authz-policy-file`: the server does not start without it. |
| `--oidc-config-file` | none | YAML file of OIDC providers under `jwtProviders`, with the keys of Substrate's `ateapi` config: `name`, `issuer`, `audiences`, and optional `certificateAuthorityFile` and `discoveryTokenFile`. It turns on the OIDC authenticator. A bearer token that is not the `--auth-token-file` token is verified as a JWT: its `iss` is a provider's issuer, its RS256 or ES256 signature verifies with a key from the issuer's discovery `jwks_uri`, its `aud` holds one of the provider's audiences, `exp` is in the future and `nbf` and `iat` are not, with 60 s of skew, and `sub` is not empty. It authenticates as `oidc:<name>:<sub>`. Other tokens get `Unauthenticated` or 401, and the server logs why. The discovery document's `issuer` must equal the provider's and its `jwks_uri` must be `https`. Each discovery and JWKS request has 10 s, follows no redirect, reads `discoveryTokenFile` (sent as a bearer) and `certificateAuthorityFile` (the only trust bundle when set) again. Keys refresh on the first token after an hour, and on an unknown `kid` at most once per minute per provider. A request waits for a refresh, at most 10 s, only when the current keys cannot verify its token. A JWKS key of a type the verifier does not know is skipped. A refresh that fails keeps the last keys for 24 hours. An issuer that is down does not stop the server. The file is read once at start, and a file with an unknown field, more than one YAML document, a duplicate name or issuer, a name outside letters, digits, `.`, `-` and `_`, a non-`https` issuer, no audiences, or `discoveryTokenFile` without `certificateAuthorityFile` ends the process. For an issuer other than the cluster's own, give `discoveryTokenFile` a dedicated audience: the server sends it to the `jwks_uri` host that the discovery document selects, on any `https` host `certificateAuthorityFile` trusts. Use an audience only `ate-env-api` accepts. The port proxy answers 401 when an `Authorization` it would forward is a JWT whose `iss` and `aud` match a provider. It needs `--authz-policy-file`: the server does not start without it. |
| `--authz-policy-file` | none | YAML or JSON file that binds principals to atespaces: `bindings`, each with `members` and `atespaces`. A member is `token:static`, `token:<name>` (a named token of `--auth-tokens-file`), `anonymous`, `mtls:<SPIFFE ID>` or `oidc:<provider>:<sub>`, and an `mtls:` or `oidc:` member may end in `*` after a `:` or `/` to match a prefix (`oidc:cluster:system:serviceaccount:team-a:*`). Field names are case-sensitive, and the file holds one YAML document. An atespace is a DNS label, or `*` for every atespace. With the file, each gRPC call, MCP request and port-proxy request (header, path and hostname forms, with each port capability authorized on each use as the principal it carries: `token:static` for a `v1` capability, the signed principal for a `v2` capability) needs a binding of its principal and the atespace it acts in: the request's `atespace` (`ate-env` when empty), the template's atespace for `CreateEnvironment`, `GetImageStatus`, `EnsureImageTemplate`, `WarmImage` and `ListPlacementDomains`, `x-env-atespace` for guest calls, the `atespace` query parameter (`ate-env` when empty) for MCP, and the target's atespace for the port proxy. Otherwise it gets `PermissionDenied` or 403 with the principal and the atespace, before `--list-environments-atespaces`, `--port-proxy-atespaces`, any control-plane call, wake or router dial. `GetServerInfo`, and `ListPlacementDomains` without a template or atespace, need a binding of the principal in any atespace. An atespace, a guest `x-env-id`, or an MCP `id` or `atespace` (also after `%2F` unescaping) that is not a DNS label gets `InvalidArgument` or 400 before the policy lookup. `GET /healthz` needs no credential. The server checks the file on each request and parses it again after a change: a valid change applies to the next request, and open gRPC streams and port-proxy WebSockets keep running. A change that fails to read or validate keeps the last valid policy and is logged once. A file that is not valid at start ends the process. `--list-environments-atespaces` and `--port-proxy-atespaces` still apply as server-wide ceilings. Without the file, each caller may use every atespace. |
| `--auth-tokens-file` | none | File of `<name>: <token>` lines, one bearer token per caller, with blank lines and `#` lines skipped. A token in `Authorization: Bearer` (gRPC, MCP, port proxy) or `X-Env-Authorization` (port proxy) authenticates as `token:<name>`. A name is a DNS label other than `static`, and a token has at least 16 characters of letters, digits, `-._~+/` before optional trailing `=`. A bad line, a repeated name or a token two names share ends the process at start, with an error that names the line and no token. Each request checks the file's stat and reads a changed file again, keeping the last good tokens when the change fails the checks or the file is missing or unreadable. A writer must replace the file atomically and must not write it in place. It works next to `--auth-token-file`, whose token is compared first and stays `token:static`. A `v1` port capability stays keyed with that token, and a `v2` port capability of `--port-capability-key-file` authenticates as `token:<name>` while the name keeps the token it was signed under. The port proxy answers 401 when an `Authorization` it would forward is a named token. It needs no `--authz-policy-file`. An error with `--insecure-no-auth`. |
| `--port-capability-key-file` | none | YAML file of the keys of `v2` port capabilities: `keys`, a list of `id` (1 to 32 bytes of `a-z`, `0-9` and `-`) and `secret` (standard base64 with padding, 32 bytes or more). The first key signs the capabilities of `MintPortCapability` (feature `port_capability_mint`), and each key verifies. The port proxy authenticates a `v2` capability as the principal it carries while the server can still authenticate that principal: `token:static` and `token:<name>` with the token it was signed under, `mtls:` with `--tls-client-ca-file`, and `oidc:<provider>:` with that provider. Each use checks the file's stat and reads a changed file again. A change that fails to read or validate keeps the last valid keys and is logged once. Removing a key revokes the capabilities it signed, and an explicit empty list (`keys: []`) refuses every `v2` capability, also at start, with a warning. A file that is missing, empty, without `keys` or not valid at start ends the process. It needs `--auth-token-file`, `--auth-tokens-file`, `--tls-client-ca-file` or `--oidc-config-file`. |
| `--insecure-no-auth` | `false` | Serve callers without authentication, as the principal `anonymous`, on a non-loopback address on purpose. Without this flag and without an authenticator (`--auth-token-file`, `--auth-tokens-file`, `--tls-client-ca-file` or `--oidc-config-file`), such an address ends the process before it listens, with an error that names the flags. A loopback address serves callers as `anonymous` without the flag. An error with any of the four authenticator flags. |
| `--allowed-hosts` | none | Comma-separated host names that HTTP callers may send in `Host`, next to IP addresses, `localhost`, names under `.localhost` and the names of `--service-name`, which are always allowed. A leading `*.` allows the names below it. Needed for a name such as an internal load balancer: `ate-env manifest --api-allowed-hosts` renders it. |
| `--service-name` | `ate-env-api` | The Kubernetes Service in front of `ate-env-api`; its in-cluster names are allowed hosts. Empty allows none of them. |
| `--atenet-connect` | `atenet-router.ate-system.svc.cluster.local:8081`, or `:8444` with `--atenet-client-cert` | The router's CONNECT listener. An empty value turns the forwarding off. |
| `--environment-store` | none | Where `ate-env-api` keeps the labels and the deadline of an environment, which Substrate has no field for. Empty keeps none, and `ate-env-api` then makes no call to Kubernetes. `configmaps` keeps one ConfigMap for each such environment in the namespace of `ate-env-api` and needs the Role that `ate-env manifest --environment-metadata` prints. The store turns on environment labels (`CreateEnvironmentRequest.labels`, `Environment.labels`, `ListEnvironmentsRequest.label_selector`, feature `labels`; up to 32 immutable labels with 1–63 byte printable ASCII keys and <= 256 byte valid UTF-8 values) and the time to live (`CreateEnvironmentRequest.time_to_live`, `SetEnvironmentTimeToLive`, feature `time_to_live`): each replica then deletes the environments whose deadline is past, every 30 s. An environment that has neither labels nor a time to live has no ConfigMap and costs no call to Kubernetes. With the store turned off again, no deadline is enforced, label queries are refused, and the ConfigMaps stay. |
| `--environment-store-qps` | `50` | With `--environment-store=configmaps`, the most requests per second this process sends to the Kubernetes API over time. A negative value sets no limit in the client and leaves the limit to the API server (API Priority and Fairness). The default of client-go, 5, is for a command-line tool. |
| `--environment-store-burst` | `100` | With `--environment-store=configmaps`, how many requests to the Kubernetes API this process can send at once before `--environment-store-qps` applies. |
| `--default-egress-policy-file` | none | File with the egress policy, as the protobuf JSON of an `EgressPolicy`, that `CreateEnvironment` writes for a request without `egress_policy`, before the environment's first wake (feature `default_egress_policy`). The server reads it once at start, and a file that is missing or not valid ends the process. A policy with no rules is valid and denies all egress. Empty writes none, and Substrate denies all egress of such an environment. A request's `egress_policy` replaces the default, and an environment keeps the policy of its create when the file changes. The default applies to every such environment in every atespace: name the hosts tasks install from, and avoid `*`. `WarmImage` probes do not get it. A `ForkEnvironment` copy gets the rules of its source, thus the default's when its source got them. |
| `--egress-policy-cache-ttl` | `10s` | The TTL of the egress gateway's policy cache, Substrate's `--egress-policy-cache-ttl`: set it to the value of your egress gateway. `SetEnvironmentEgressPolicy` with `wait_for_enforcement` waits `max(TTL + 5s, 7s)` after a write that removes access. 0 is valid, and a negative value ends the process. `ate-env manifest --egress-policy-cache-ttl` renders it. |
| `--port-proxy-atespaces` | `ate-env` | Comma-separated atespaces whose environments the forwarding reaches; `*` means any atespace the router serves. An empty value is an error. A request that names no atespace targets `ate-env`, thus list it to serve such requests. |
| `--atenet-client-cert` | none | PEM credential bundle presented to the router's TLS listeners: the pod identity bundle the kubelet projects. With it, `--atenet` and `--atenet-connect` default to the TLS ports (443 and 8444), which are the only ones Substrate v0.6.0 serves. Re-read at every handshake. |
| `--atenet-ca-file` | none | PEM trust bundle that signs the router's serving certificate, the servicedns bundle. Required with `--atenet-client-cert`; re-read at every handshake. |
| `--atenet-server-name` | `atenet-router.ate-system.svc` | Name the router's serving certificate must carry. |
| `--ateapi-ca-file` | none | PEM trust bundle that signs the control plane's serving certificate (the servicedns bundle). With it, the server verifies that certificate for `--ateapi-server-name`. Without it, `--skip-verify` (default `true`) decides, and the server logs a warning when it skips verification. `--skip-verify=true` next to it fails at startup. The file is read again when its size or modification time changes. `ate-env manifest` sets it with router TLS on. |
| `--ateapi-server-name` | `api.ate-system.svc` | Name the control plane's serving certificate must carry, whatever address `--ateapi` dials (for example a port-forward). |
| `--port-proxy-trusted-origins` | none | Comma-separated browser origins allowed to use the path form and the hostname form. |
| `--port-proxy-host-suffix` | none | Domain name of two labels or more that turns on the hostname form: `<port>-<id>.<domain>` and `<port>-<id>.<atespace>.<domain>` reach an environment port. The domain and each name below it serve environment ports only. Empty leaves the form off. With an empty `--atenet-connect` the port proxy is off, and `ate-env-api` does not start with a suffix. `ate-env manifest --port-proxy-host-suffix` renders it. |
| `--port-proxy-response-header-timeout` | `0`, no limit | Bound on the wait for a daemon's response headers. Without it, the caller's deadline ends the wait. |
| `--port-proxy-wake-wait-cap` | `1m` | The longest wait that a request gets with `X-Env-Wake-Wait` while its environment wakes; a larger value in the header is cut to it. `0` or less turns the wait off: the header is still validated and stripped. |
