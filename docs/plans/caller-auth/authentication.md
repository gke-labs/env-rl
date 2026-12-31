# Plan: TLS on the API listener and caller authentication

Status: proposal against `main` at `27f4031` and Substrate `v1.0.0`. Part 1 of the
[caller-auth plan](./README.md), which has the findings on `main` and the principal model. Rows
`CA-1` to `CA-6`, `CA-12` to `CA-17`, `CA-19`, `CA-22` to `CA-27`, `CA-32` to `CA-35`, `CA-37`,
`CA-42` and `CA-44` to `CA-50` of [acceptance-criteria.md](./acceptance-criteria.md). Issue: #44.

## Goal

Close known gap 1 of the [threat model](../../security/threat-model.md#known-gaps) and the caller
half of gap 3:

- `ate-env-api` serves TLS itself. Plaintext needs a flag that says so.
- The binary refuses to serve unauthenticated callers on a non-loopback address unless a flag says
  so. Today only the manifest gives a token by default.
- Callers in the cluster authenticate with a pod certificate (mTLS) or an OIDC ID token, such as a
  projected Kubernetes ServiceAccount token or a Google ID token. The static token stays.

## Design

### TLS on the listener

New flags on `ate-env-api`:

| Flag                  | Meaning                                                                                                    |
| --------------------- | ---------------------------------------------------------------------------------------------------------- |
| `-tls-cert-file`      | PEM certificate chain the listener presents. Needs `-tls-key-file`.                                        |
| `-tls-key-file`       | PEM private key. It can be the same file as `-tls-cert-file` (a credential bundle, as podcert writes one). |
| `-tls-client-ca-file` | PEM trust bundle for client certificates. Turns on the mTLS authenticator. Needs the two flags above.      |
| `-insecure-plaintext` | Serve plaintext on a non-loopback address. Refused next to `-tls-cert-file`.                               |
| `-insecure-no-auth`   | Serve without an authenticator on a non-loopback address. Refused next to an authenticator flag.           |

- With `-tls-cert-file` and `-tls-key-file`, the listener serves TLS 1.2 and later, with ALPN `h2`
  and `http/1.1`. gRPC, MCP, the port proxy and `/healthz` stay on the one listener and keep their
  routing, `hostcheck` and the port proxy dispatch.
- One flag of a required pair alone is an error at start (`CA-1`, `CA-5`).
- The server reads both files at start and fails before it listens when they do not parse or do not
  match. At each handshake it checks the files' stat and reloads them when they changed, with the
  cache that `internal/routertls` already uses for the router bundle. A reload that fails keeps the
  last good certificate and logs the error. Rotation by cert-manager, by a Secret update or by the
  kubelet's podcert projection then needs no restart.
- One flag sets one certificate, without SNI selection. The hostname form of the port proxy
  (`--port-proxy-host-suffix`) needs a certificate whose names cover `*.<suffix>` and
  `*.<atespace>.<suffix>`, or a TLS front proxy that re-encrypts to `ate-env-api`.

Certificate sources, all through the same two flags:

| Source                   | How `ate-env-api` gets it                                                                                                                                         | Names                                       |
| ------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------- |
| Substrate podcert        | A `PodCertificate` projection with signer `servicedns.podcert.ate.dev/identity`, one credential bundle file for both flags. Clients trust its ClusterTrustBundle. | `ate-env-api.<namespace>.svc` only          |
| cert-manager, any Secret | A `kubernetes.io/tls` Secret mounted at a path, `tls.crt` and `tls.key`.                                                                                          | What the Certificate or the operator names. |
| File                     | Any path, for a deployment outside Kubernetes.                                                                                                                    | Any                                         |

### Plaintext only by explicit opt-in

- Without `-tls-cert-file`, the server starts only when `-listen` is a loopback address or
  `-insecure-plaintext` is set. Otherwise it exits before it listens, with an error that names both
  ways out (`CA-3`).
- With `-insecure-plaintext`, the server behaves as today (HTTP/1.1 and h2c). The flag name carries
  the risk, thus the server logs no warning.
- A loopback listener stays plaintext without the flag. Nothing off the host reaches it.
- A1 adds the flag and the warning. Until A4, the flag only silences the warning. A4 makes the flag
  a requirement.

### Authentication required

- Without any authenticator (`-auth-token-file`, `-auth-tokens-file`, `-tls-client-ca-file`,
  `-oidc-config-file`), the server starts only on a loopback address or with `-insecure-no-auth`
  (`CA-4`). The flag name matches the manifest's. The principal of every request is then
  `anonymous`.
- `-insecure-no-auth` next to an authenticator flag is an error at start.
- A1 adds the flag. A4 makes it a requirement.
- This closes the gap-1 sentence "A deployment that is not made with `ate-env manifest` has no
  authentication unless it sets `-auth-token-file`". It also makes the gap-3 note "relying on
  `-auth-token-file`" true for every deployment: the unwrapped gRPC handler on `/` always has an
  authenticator in front of it.

### Authenticators

One chain runs for gRPC (interceptors), MCP (HTTP wrapper) and the port proxy. It returns a
principal, or `Unauthenticated` for gRPC and `401` for HTTP. The port proxy's `Options.Authenticate`
changes from `func(credential string) error` to a function of the `*http.Request` that returns the
principal, because the mTLS identity is in `r.TLS`.

`-tls-client-ca-file` and `-oidc-config-file` each need `-authz-policy-file`. Without it the server
exits at start with an error that names both flags (`CA-32`, `CA-33`), as
[authorization.md](./authorization.md#default-on-upgrade) explains.

1. **Client certificate.** With `-tls-client-ca-file`, the TLS layer asks for a client certificate
   and verifies one when the client sends it, as `tls.VerifyClientCertIfGiven` does, against the
   bundle as it is at the handshake. A client that sends no certificate still completes the
   handshake, so token and OIDC callers share the listener. A certificate that does not chain to the
   bundle fails the handshake. The server reloads the bundle on change, as it reloads the serving
   certificate.
   - The principal is `mtls:` and the leaf's URI SAN, which must be one `spiffe://` URI. A verified
     certificate with no SPIFFE ID, or with more than one URI SAN, gets `Unauthenticated` (`CA-5`).
     The podidentity signer writes exactly one.
   - Each CA in the bundle can sign each SPIFFE ID. Two CAs in one bundle, such as the podidentity
     bundles of two clusters, give one principal to certificates with one ID (`CA-5`). Operators use
     one bundle per trust domain. A list of allowed trust domains is a possible follow-up.
   - No other part of the certificate (CN, DNS SANs) names a principal.
2. **Static token.** As today, from `Authorization: Bearer` (gRPC, MCP, the port proxy's default
   form) or `X-Env-Authorization` (port proxy). Principal `token:static` (`CA-13`).
3. **OIDC ID token.** With `-oidc-config-file`, a bearer value that is not the static token is
   verified as a JWT (`CA-6`). The file uses the keys of Substrate's `ateapi` config
   (`internal/apiconfig/authn.go:27-36`), so an operator can copy a provider:

   ```yaml
   jwtProviders:
     - name: cluster # the <provider> of oidc:<provider>:<subject>; unique
       issuer: https://container.googleapis.com/v1/projects/p/locations/l/clusters/c
       audiences: [ate-env-api] # the token's aud must hold one of them
       certificateAuthorityFile: "" # optional, PEM for the issuer's TLS
       discoveryTokenFile: "" # optional, bearer for discovery and the JWKS
     - name: google
       issuer: https://accounts.google.com
       audiences: [https://ate-env-api.example.com]
   ```

   - `issuer` is an `https` URL. Names and issuers are unique. A name holds no `:` and no `*`, so
     `oidc:<name>:<sub>` splits one way and a policy prefix cannot span providers. A provider with
     `discoveryTokenFile` needs `certificateAuthorityFile`. A file that fails these checks or has an
     unknown field ends the process at start (`CA-27`).
   - The server fetches `<issuer>/.well-known/openid-configuration` and the `jwks_uri` keys, each
     fetch bounded by 10 seconds. The document's `issuer` must equal the provider's exactly, and its
     `jwks_uri` must be an `https` URL. Otherwise the provider's tokens fail and the log says why
     (`CA-23`).
   - With `discoveryTokenFile`, the server reads the token file and `certificateAuthorityFile` again
     for each discovery and JWKS request, because the kubelet rewrites a projected token before it
     expires (one hour by default). Those requests verify the server with `certificateAuthorityFile`
     alone, never the system roots (`CA-24`).
   - The server refreshes the keys every hour, and on an unknown `kid` at most once per minute per
     provider. Concurrent requests share one refresh, and a request waits for it at most 10 seconds
     (`CA-25`).
   - A refresh that fails keeps the last keys for up to 24 hours and logs the error. After 24 hours
     without a refresh that works, the provider's tokens fail (`CA-26`). An issuer that is down at
     start does not stop the server. Its tokens fail until discovery works, and the log says why.
   - A token passes when its `iss` equals a provider's issuer, its signature verifies with a key of
     that provider, its `aud` holds one of the provider's audiences, `exp` is in the future and
     `nbf` and `iat` are not, with 60 seconds of skew, and its `sub` is present and not empty. The
     verifier accepts RS256 and ES256. It refuses `none` and HMAC algorithms. The principal is
     `oidc:<name>:<sub>`.
   - The config file is read once at start. A change needs a restart, as
     `--default-egress-policy-file`.

A request with no credential, or with a credential that no authenticator accepts, gets the same
`Unauthenticated` message as today. The server log names the reason, at most once per second per
reason. The caller sees no reason, so a probe learns nothing about which authenticators are on.

### One credential per request

A request that presents a client certificate and also an API credential gets `Unauthenticated`
(`CA-14`):

- On gRPC and MCP, the API credential is `Authorization`.
- On the port proxy, the API credentials are `X-Env-Authorization` and a port capability (Basic
  `Authorization` with the user `ate-env-capability`). The proxy never forwards either. Any other
  `Authorization` next to a client certificate belongs to the daemon, and the proxy forwards it.
- With `-auth-token-file`, the port proxy compares each `Authorization` value it would forward with
  the static token in constant time, with or without a client certificate. A match gets `401`, so
  the static token never reaches a daemon (`CA-13`). This also covers a request that authenticates
  with `X-Env-Authorization` and carries the token in `Authorization` too.
- With `-oidc-config-file`, the port proxy reads the `iss` and `aud` claims of each `Authorization`
  value it would forward, Bearer or bare as in `CA-13`, without a signature check. It answers `401`
  when `iss` equals a provider's issuer and `aud` holds one of that provider's audiences (`CA-35`).
  Thus code in an environment never receives an `ate-env-api` ID token to replay. A daemon's own
  token, with another issuer or audience, reaches the daemon unchanged. The check only refuses to
  forward, so it needs no signature.

A silent choice would hide a misconfigured client, and on the port proxy it would decide whether a
header reaches a daemon. Thus the server refuses. Today the port proxy treats `Authorization` as the
API's and drops it (`PP-9` of [port-proxy](../port-proxy/acceptance-criteria.md)). A5 updates that
row for requests with a client certificate.

### Port capabilities

Capabilities stay keyed with the static token, and only a server with `-auth-token-file` accepts
them. A capability authenticates as `token:static`. A server-minted capability for mTLS and OIDC
callers is a follow-up (open question 3), planned in [port-capabilities.md](./port-capabilities.md).

### Named static tokens

Callers without a client certificate or an OIDC issuer share `token:static`, so the policy cannot
tell them apart. `-auth-tokens-file` gives each such caller a token and a principal of its own (open
question 2).

```text
# <name>: <token>
alice: 3q2-7wzXH0rJb9kVY1uPm4
bob: 9fT.k2LmQx8sZ0aWe7_Rg6
```

- **Format.** One `<name>: <token>` per line, split at the first `:`, with blank lines and `#` lines
  skipped. A name is a DNS label other than `static`, the principal is `token:<name>`. A token has
  at least 16 characters of the RFC 6750 `b64token` set before optional trailing `=`, so it fits a
  `Bearer` header and has no `:`. The file is not YAML, so a token of digits stays a string. A bad
  line, a repeated name, a token two names share, or a file with no token ends the process at start.
  The error names the line and neither the name nor the token, because a line written token first
  would show the token as its name (`CA-44`).
- **Reload.** As `-auth-token-file`, each authentication checks the file's stat and parses it again
  when it changed. A Secret update swaps the file. A change that fails the checks, a missing file or
  an unreadable file keeps the last good tokens and logs why. Removing a line revokes its token from
  the next request on, and a changed file with no token revokes every token. A missing file keeps
  the tokens, because a Secret update swaps the file and never removes it, and an unreadable file
  keeps them until the server can read it (`CA-46`).
- **Order.** The static token is compared first and stays `token:static`. The named tokens come
  next, then OIDC. Each request compares the SHA-256 of its credential with that of every named
  token in constant time, with no early exit, so the time shows no token length. A named token equal
  to the static token authenticates as `token:static`. An unreadable `-auth-token-file` gives every
  request `internal error`, as on `main`, before the named tokens run. Both token flags can be set,
  and a migration adds named tokens next to the static one (`CA-45`).
- **Flags.** `-insecure-no-auth` with `-auth-tokens-file` is an error at start, and the flag counts
  as an authenticator for the warning and for `CA-4`. It does not need `-authz-policy-file`: an
  operator issues each named token, as the static one, and without a policy each named caller can
  use every atespace, as `token:static` can (`CA-47`).
- **One credential.** A named token is an API credential. Next to a client certificate it is
  refused, as the static token is (`CA-14`).
- **Policy.** A member can be `token:<name>`, matched exactly. `token:*` is not a member: it would
  also match `token:static` (`CA-48`).
- **Port proxy.** A named token in `X-Env-Authorization`, or in `Authorization` without it,
  authenticates the request. Each `Authorization` value the proxy would forward is compared with
  every named token, as with the static token in `CA-13`, and a match gets `401` (`CA-49`).
- **Port capabilities.** They stay keyed with the static token and authenticate as `token:static`. A
  named-token caller does not hold the static token, so it cannot compute one, and a capability
  keyed with a named token gets `401` (`CA-49`). It sends its token in `X-Env-Authorization` or
  `Authorization`. A capability per principal belongs to the port-capabilities plan.
- **Spans.** `enduser.id` carries `token:<name>`, never the token (`CA-45`, `CA-37`).
- **Manifest.** As A3a and A7 follow their server flags, `ate-env manifest --auth-tokens-secret`
  renders it (`CA-50`, #326). It mounts key `tokens` of the Secret as a directory and passes
  `-auth-tokens-file`.

### Clients

- **Go** (`clients/go`): an `https://` endpoint dials TLS with the system roots. A new
  `ClientOptions.TLSConfig *tls.Config` sets roots, the server name and a client certificate
  (`GetClientCertificate` can reload a podcert bundle). A bare `host:port` or `http://` stays
  plaintext. `DialOptions` still override (`CA-12`).
- **Python** (`ate_env_rl.Client`): an `https://` endpoint uses `grpc.ssl_channel_credentials()`
  when `credentials` is not given. `SUBSTRATE_ENV_TLS_CA_FILE`, `SUBSTRATE_ENV_TLS_SERVER_NAME`
  (`grpc.ssl_target_name_override`) and `SUBSTRATE_ENV_TLS_CLIENT_CERT` (one credential bundle) set
  the roots, the name and a client certificate. The fleet config passes them through (`CA-12`).
- **CLI** (`ate-env`): `--api https://...`, `--tls-ca-file`, `--tls-server-name` and
  `--tls-client-cert`, each with the `SUBSTRATE_ENV_*` default above (`CA-12`).
- A TLS option or variable with a plaintext endpoint is an error that names `https://`. A
  `SUBSTRATE_ENV_TLS_*` variable that is set while `SUBSTRATE_ENV_API` is a bare `host:port` hits
  this error, which keeps a forgotten scheme from sending the token in plaintext.
- **Token files.** ID tokens expire. Go `ClientOptions.AuthTokenFile`, Python `auth_token_file` and
  `SUBSTRATE_ENV_AUTH_TOKEN_FILE` read the token from a file and read it again when its stat
  changes, as `BearerAuth` does on the server (`CA-15`). `fileTokenCreds` in `internal/ate` instead
  reads its file on each RPC, with no stat check
  ([client.go:290-299](../../../internal/ate/client.go#L290-L299)). This serves a kubelet-projected
  ServiceAccount token, which the kubelet rewrites before it expires.
  - An explicit argument wins over the variables. A token argument and a token file argument
    together are an error. `SUBSTRATE_ENV_AUTH_TOKEN` and `SUBSTRATE_ENV_AUTH_TOKEN_FILE` together,
    with no argument, are an error.
  - The CLI reads `--auth-token-file` and `SUBSTRATE_ENV_AUTH_TOKEN` today, and not
    `SUBSTRATE_ENV_AUTH_TOKEN_FILE` ([main.go:67](../../../cmd/ate-env/main.go#L67)). A8 adds the
    variable as the default of `--auth-token-file`, with the rules above.
  - `bench prewarm` takes only a literal `-token` today, which shows in `ps` and the shell history.
    It gets `-auth-token-file`, with the default `SUBSTRATE_ENV_AUTH_TOKEN_FILE`, and passes it as
    `AuthTokenFile`. An explicit flag wins over the variable, and `-token` with `-auth-token-file`
    is an error (`CA-15`).
- The SWE-bench loader builds its Go client in `NewEnvBackend` with no `TLSConfig`
  ([backend.go:432](../../../internal/benchmarking/swebench/backend.go#L432)), so an `https://`
  endpoint trusts only the system roots. A2 adds `-tls-ca-file` and `-tls-server-name` to
  `swebench-loader` and passes them as `TLSConfig` (`CA-12`). `bench prewarm` builds its client the
  same way and takes the same two flags (`CA-12`). The Harbor provider uses the Python client for
  gRPC.
- E2B, NeMo Gym and OpenHands also build their own HTTP clients for the port proxy with `http://`
  URLs. Each gets its own pull request (I1 to I3) that adds `https://` and the CA file, before the
  manifest default flips.
- **HTTP clients.** `ate_env_rl.tls_context_from_env(endpoint)` returns an `ssl.SSLContext` from the
  same variables, with the same checks, or `None` for a plaintext endpoint. With
  `SUBSTRATE_ENV_TLS_SERVER_NAME`, the context replaces the host that httpx, websockets, aiohttp or
  asyncio pass to `wrap_socket` or `wrap_bio`, so a caller passes only the context (`CA-42`). I1 to
  I3 use it.

### `ate-env manifest`

- `--api-tls` takes `podcert`, `secret` or `off` (`CA-16`):
  - `podcert` projects a `servicedns` PodCertificate and passes the bundle to both TLS flags. It
    needs `--api-router-tls`, which already needs podcert.
  - `secret` mounts the `kubernetes.io/tls` Secret named by `--api-tls-secret`. cert-manager writes
    one.
  - `off` renders `-insecure-plaintext`.
  - With TLS on, the readiness probe uses `scheme: HTTPS`.
  - `--api-tls=podcert` with `--api-router-tls=false` fails without output.
- The default is `off` in A3a and becomes `podcert` in A3b (`CA-22`), after the integrations speak
  TLS.
- `--api-client-ca=podidentity` projects the podidentity ClusterTrustBundle and passes it to
  `-tls-client-ca-file` (`CA-17`).
- `--api-client-ca` and `--api-oidc-config-file` each need `--api-authz-policy-file`. Without it,
  the command fails with no output and an error that names it (`CA-34`).
- `--api-oidc-config-file` renders a local file into a ConfigMap, mounts it, and puts its hash in a
  pod annotation, as `--default-egress-policy-file` plans. It checks the file's schema and the start
  checks of `CA-27` offline, and fetches no discovery document.
- The discovery mounts have one trigger: a provider whose `discoveryTokenFile` is
  `/var/run/secrets/ate-env-oidc/token`. The flag then mounts a projected ServiceAccount token there
  and the namespace's `kube-root-ca.crt` at `/var/run/secrets/ate-env-oidc/ca.crt`, which the
  provider names as `certificateAuthorityFile`. It also binds the
  `system:service-account-issuer-discovery` ClusterRole to the `ate-env-api` ServiceAccount
  (`CA-17`). A file whose providers do not name that path, such as one with external issuers only,
  gets neither the mounts nor the ClusterRoleBinding. A provider that names one of the two files
  without the other, or another file in `/var/run/secrets/ate-env-oidc`, fails with no output.
- `--api-client-ca` with `--api-tls=off`, and either flag with `--insecure-no-auth`, fail with no
  output (`CA-17`) because `ate-env-api` refuses both at start. With `--network-policy`,
  `--api-oidc-config-file` requires `--network-policy-kube-api` for cluster-issuer providers and
  `--network-policy-oidc-issuer` for external providers (both for mixed configs) and fails with no
  output otherwise (`MH-10`, `MH-17`).
- `--insecure-no-auth` keeps its meaning and also renders `-insecure-no-auth` for the binary.

## Compatibility and upgrade

| Deployment                                            | After A1 to A3b                                                                                     | After A4                                                      |
| ----------------------------------------------------- | --------------------------------------------------------------------------------------------------- | ------------------------------------------------------------- |
| Manifest, defaults                                    | TLS with podcert from A3b, token as before. Clients switch to `https://`.                           | Unchanged.                                                    |
| Manifest, `--api-tls=off`                             | Plaintext, as today.                                                                                | Unchanged: the manifest renders `-insecure-plaintext`.        |
| Hand-written, `-auth-token-file`, no TLS flag         | Plaintext with a start warning.                                                                     | Exits at start. Add TLS flags or `-insecure-plaintext`.       |
| Hand-written, no token                                | Unauthenticated with a start warning, as today.                                                     | Exits at start. Add an authenticator or `-insecure-no-auth`.  |
| `kubectl port-forward` dev loop                       | `--api https://127.0.0.1:7777`, `--tls-server-name ate-env-api.ate-env.svc`, `--tls-ca-file ca.pem` | Same.                                                         |
| In-cluster client of `ate-env-api.ate-env:7777`       | Fails the name check. Use `https://ate-env-api.ate-env.svc:7777` or set the name.                   | Same.                                                         |
| TLS front proxy that dials `ate-env-api` in plaintext | Works.                                                                                              | Needs backend TLS to `ate-env-api`, or `-insecure-plaintext`. |

- The dev loop's `ca.pem` is the servicedns ClusterTrustBundle. The deployment docs give the
  `kubectl get clustertrustbundles` command that writes it. CUJ 5 accepts three flags (or their
  `SUBSTRATE_ENV_*` variables). A developer who wants none deploys with `--api-tls=off`.
- A client that sends `https://` to a plaintext server fails its handshake, and a plaintext client
  to a TLS server fails its first call. Both errors name the endpoint. A3b moves the Kind e2e job
  and the smoke test to TLS, and updates the integration docs to the `.svc` name.
- The Go and Python clients change the meaning of `https://` from "plaintext" to "TLS". Explicit
  credentials (Go `DialOptions`, Python `credentials`) keep working. Only a caller that writes
  `https://` for a plaintext server breaks. The release note says so.

## Security

Threat-model rows this part changes, in the pull request that changes the behavior:

- Boundary 1, "Token theft on the network": TLS on the listener (A1, A3b).
- Boundary 1, "Unauthenticated use of the API": the binary refuses no-auth (A4), mTLS and OIDC (A5,
  A6), the one-credential rule.
- Server telemetry, "Data in server spans": the server span carries the principal as `enduser.id`
  (A5). The row's "No attribute carries a caller identity" changes.
- Known gaps 1 and 3: rewritten by A4.
- New risks:
  - An OIDC provider with a broad audience lets in every workload that can mint such a token. The
    docs say to use an audience only `ate-env-api` accepts.
  - The OIDC verifier is new attack surface: a JWT parser and an HTTPS client to the issuer. A6
    verifies with `github.com/go-jose/go-jose/v4`, already in the module graph (open question 4).
  - A7's discovery binding lets `ate-env-api` read the cluster's OIDC discovery document and keys.
    Both are public keys. A7 renders it only for a provider that names the discovery token path.
  - The port proxy forwards an `Authorization` that is not the API's credential to the daemon. It
    answers `401` instead when the value is the static token or a token whose `iss` and `aud` match
    a configured provider (`CA-13`, `CA-35`).
  - `-insecure-plaintext` and `-insecure-no-auth` remain. Their names carry the risk.

## Alternatives

- **TLS only in a front proxy or a service mesh.** Works today. It leaves the hop to the pod in
  plaintext unless the mesh covers it, and every deployment needs its own proxy.
  `-insecure-plaintext` keeps this setup possible, and the plan does not make it the default.
- **Kubernetes TokenReview for ServiceAccount tokens.** It needs a Kubernetes API token in the pod,
  which the manifest mounts only with `--environment-metadata`
  ([manifest.go:1463](../../../cmd/ate-env/manifest.go#L1463)), and one API call per new token. OIDC
  discovery verifies offline and also covers Google ID tokens.
- **Require client certificates on the listener (`RequireAndVerifyClientCert`).** Simpler, but it
  locks out token and OIDC callers and every port-forward user without a pod certificate.

## Decisions

Proposed, to be decided in the review:

- **CA-A:** `ate-env-api` serves TLS itself, from files, with reload on change. One certificate.
- **CA-B:** Plaintext and no-auth need `-insecure-plaintext` and `-insecure-no-auth` on a
  non-loopback address. The flip lands one release after the manifest defaults to TLS.
- **CA-C:** The manifest defaults to podcert serving certificates, once the integrations speak TLS.
  cert-manager and other Secrets are one flag away.
- **CA-D:** mTLS identity is the SPIFFE URI SAN only. Client certificates are optional at the TLS
  layer.
- **CA-E:** OIDC providers are a file read at start, with Substrate's keys. The principal includes
  the provider name.
- **CA-F:** A client certificate plus an API credential is refused.
- **CA-G:** Port capabilities stay keyed with the static token and authenticate as `token:static`.
- **CA-H:** An `https://` endpoint means TLS in the Go and Python clients.
- **CA-O:** Named static tokens come from a line file with reload, give `token:<name>`, and need no
  policy. Port capabilities stay `token:static`.

## Testing

- Unit tests in `cmd/ate-env-api` start the real listener on `127.0.0.1:0` with certificates from a
  test CA (`crypto/x509` in the test), and call gRPC, MCP, the port proxy and `/healthz` over TLS.
- The OIDC tests run an `httptest.NewTLSServer` issuer that serves discovery and a JWKS, and sign
  tokens with a test key. No test reaches a real issuer.
- The start checks (`CA-3`, `CA-4`, `CA-32`, `CA-33`) run the flag validation function, as
  `checkPortProxyHostSuffix` is tested today.
- `CA-19` deploys with the manifest defaults in the Kind E2E job and calls over TLS with the static
  token. `CA-21` adds an OIDC provider for the Kind cluster's issuer, with the mounts of `CA-17`.

## Pull requests

One change per pull request, in this order:

1. **A1** Server TLS: `-tls-cert-file`, `-tls-key-file`, reload, and `-insecure-plaintext` and
   `-insecure-no-auth` as flags that silence the start warnings (`CA-1`, `CA-2`). Threat model:
   "Token theft" row.
2. **A2** Clients: Go `TLSConfig` and `https://`, Python `https://` and the TLS variables, CLI flags
   and `swebench-loader`'s TLS flags (`CA-12`). Depends on A1 for its tests.
3. **A3a** Manifest `--api-tls`, default `off`, the HTTPS readiness probe, deployment docs with the
   port-forward loop (`CA-16`). Depends on A2.
4. **I1 to I3** TLS for the HTTP clients of OpenHands, E2B and NeMo Gym to the port proxy, one pull
   request each, under each integration's plan. A pull request before them adds
   `tls_context_from_env` (`CA-42`), which they use. Depend on A3a for a test deployment.
5. **A3b** Manifest default `podcert`, Kind e2e and the smoke test on TLS, integration docs on the
   `.svc` name (`CA-22`, `CA-19`). Depends on I1 to I3.
6. **A4** Refuse plaintext and no-auth without the flags (`CA-3`, `CA-4`). Threat model gaps 1
   and 3. Depends on A3b and A6, one release after A3b.
7. **A5** Principal in the context, the authenticator chain, `token:static`, the mTLS authenticator,
   the new `Options.Authenticate`, the one-credential rule, the start refusal without a policy and
   the `PP-9` update (`CA-5`, `CA-13`, `CA-14`, `CA-32`, `CA-37`). Threat model: "Data in server
   spans" for `enduser.id`. Depends on A1. Until Z1 adds `-authz-policy-file`, the binary does not
   start with `-tls-client-ca-file`. The tests build the listener without the start check.
8. **A6** OIDC authenticator, `-oidc-config-file`, its start refusal without a policy, and the port
   proxy's refusal to forward an ID token (`CA-6`, `CA-23` to `CA-27`, `CA-33`, `CA-35`). Depends on
   A5.
9. **A7** Manifest `--api-client-ca` and `--api-oidc-config-file`, each only next to
   `--api-authz-policy-file` (`CA-17`, `CA-34`). Depends on A3a, A6 and Z3, which follows Z1.
10. **A8** Clients' token files and the CLI's `SUBSTRATE_ENV_AUTH_TOKEN_FILE` (`CA-15`). It does not
    need the server. It is useful after A6.
11. **A9** Named static tokens: `-auth-tokens-file`, the `token:<name>` policy member and the port
    proxy's refusal to forward a named token (`CA-44` to `CA-49`). Threat model: "Unauthenticated
    use of the API" and "One caller acts on the environments of another caller". Depends on A6 and
    Z2.
12. **A10** Manifest `--auth-tokens-secret` (`CA-50`). Depends on A9.

## Open questions

1. Should A4 refuse plaintext in the same release as A3b, or after one release of warnings
   (proposed)? Decided: after one release of warnings. A4 lands one release after the release that
   ships A3b's TLS default (#200), which v0.3.0 shipped. Thus a v0.2.1 deployment gets one release
   of start warnings, v0.3.0, before the refusal.
2. Per-caller static tokens (`-auth-tokens-file` with `name: token` lines, principals
   `token:<name>`) would give distinct principals without OIDC or certificates. Add them in this
   plan, or wait for a user? Added in this plan: callers without mTLS or OIDC share `token:static`
   otherwise. See [Named static tokens](#named-static-tokens) and A9.
3. mTLS and OIDC callers cannot compute a port capability. Add a server RPC that mints one for the
   caller's principal, keyed with a server secret, in a follow-up plan? Planned in
   [port-capabilities.md](./port-capabilities.md) (`CA-60` to `CA-78`).
4. OIDC library: `github.com/coreos/go-oidc/v3` (well known, one new module), or a small verifier on
   `github.com/go-jose/go-jose/v4`, which is already in `go.sum` as an indirect dependency? A6 took
   go-jose v4: no new module, and go-oidc's key cache has neither the hourly refresh nor the 24-hour
   limit of `CA-25` and `CA-26`.
5. Python's `ssl_channel_credentials` reads the client certificate once. A long-lived Python client
   with a podcert certificate fails after rotation. Document "recreate the client", or reload in the
   client?
