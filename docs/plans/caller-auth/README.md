# Plan: TLS, caller authentication and per-caller authorization

Status: proposal against `main` at `27f4031` and Substrate `v1.0.0`. No pull request is implemented.
The criteria are rows `CA-1` to `CA-42` and `CA-60` to `CA-78` of
[acceptance-criteria.md](./acceptance-criteria.md). Decisions `CA-A` to `CA-N` and `CA-T` to `CA-Z`
are proposals until the review. Issue: #44.

The plan has three parts, which land in this order:

1. [authentication.md](./authentication.md): TLS on the API listener, plaintext only by explicit
   opt-in, and mTLS and OIDC authenticators next to the static token. It closes known gap 1 and the
   caller half of gap 3 of the [threat model](../../security/threat-model.md#known-gaps). Rows
   `CA-1` to `CA-6`, `CA-12` to `CA-17`, `CA-19`, `CA-22` to `CA-27`, `CA-32` to `CA-35`, `CA-37`
   and `CA-42`.
2. [authorization.md](./authorization.md): a policy file that binds principals to atespaces, checked
   on every RPC, on MCP and on the port proxy. It closes known gap 2. Rows `CA-7` to `CA-11`,
   `CA-18`, `CA-20`, `CA-21`, `CA-28` to `CA-31`, `CA-36` and `CA-38` to `CA-41`.
3. [port-capabilities.md](./port-capabilities.md): a server RPC that mints a port capability bound
   to the caller's principal, keyed with a server key, so the port proxy authorizes each use as that
   principal. It follows part 2. Rows `CA-60` to `CA-78`.

#44 numbers the first part `CA-1..6, 12` and the second `CA-7..11`. Rows `CA-13` to `CA-42` are new.
Authorization needs a caller identity that is more than "has the token", thus it starts after the
principal model of part 1 lands.

## Goal

- CUJ 1: As an operator, I should be able to deploy `ate-env-api` so that the caller credential and
  all environment data travel encrypted, with no proxy in front.
- CUJ 2: As an operator, I should get an error at start when a deployment would serve plaintext or
  unauthenticated callers by accident, and keep both possible when I ask for them by name.
- CUJ 3: As an RL job in the cluster, I should be able to authenticate with my Kubernetes identity
  (a projected ServiceAccount token or a pod certificate), so that I hold no shared secret.
- CUJ 4: As an operator, I should be able to let team A use atespace `a` and team B use atespace
  `b`, so that a job of one team cannot read, run commands in, or delete the environments of the
  other.
- CUJ 5: As a developer with `kubectl port-forward`, I should keep a working dev loop.

## Findings on `main`

### The listener

- `ate-env-api` serves gRPC, MCP (`/v1alpha/envs/{id}/mcp`), the port proxy and `/healthz` on one
  listener, `-listen` with default `0.0.0.0:7777`
  ([main.go:156](../../../cmd/ate-env-api/main.go#L156), mux at `:382-387`, port proxy dispatch at
  `:392-423`).
- The listener speaks HTTP/1.1 and unencrypted HTTP/2 only (`newHTTPServer`, `:634-647`) and starts
  with `srv.ListenAndServe()` (`:466`). There is no TLS flag. The manifest's readiness probe is an
  `HTTPGet` on `/healthz` with the default scheme
  ([manifest.go:1608-1615](../../../cmd/ate-env/manifest.go#L1608-L1615)).
- The Go client strips `https://` from the endpoint and always dials with
  `insecure.NewCredentials()` ([client.go:193-195](../../../clients/go/client.go#L193-L195)). The
  Python client is plaintext unless the caller passes `credentials`, "even for an https:// endpoint"
  ([client.py:213-216](../../../clients/python/src/ate_env_rl/client.py#L213-L216), `:261-268`). The
  CLI has no TLS flag.
- The E2B, NeMo Gym and OpenHands integrations reach the port proxy with their own HTTP clients and
  `http://` URLs (for example `endpoint_base` in
  [provider.py:317](../../../integrations/nemo-gym/src/nemo_gym_substrate/provider.py#L317)). Their
  docs name the in-cluster endpoint `ate-env-api.ate-env:7777`
  ([nemo-gym README:84](../../../integrations/nemo-gym/README.md#L84)).

### Authentication

- One authenticator exists: `apiservice.BearerAuth`, a single static token from `-auth-token-file`
  ([main.go:176](../../../cmd/ate-env-api/main.go#L176),
  [auth.go:41-48](../../../internal/apiservice/auth.go#L41-L48)). It compares in constant time
  (`:108-122`) and reads the file again when its stat changes (`:79-102`).
- Without `-auth-token-file`, the binary serves every caller and only logs a warning on a
  non-loopback address ([main.go:245-252](../../../cmd/ate-env-api/main.go#L245-L252)).
  `ate-env manifest` mounts a token by default and drops it with `--insecure-no-auth`
  ([manifest.go:356-370](../../../cmd/ate-env/manifest.go#L356-L370), `:736`, `:1522-1537`).
- The gRPC interceptors, the MCP wrapper and the port proxy call the same `BearerAuth`
  ([main.go:602-621](../../../cmd/ate-env-api/main.go#L602-L621), `:359-362`, `:653-661`). The check
  answers yes or no. No caller identity reaches a handler. The port proxy's `Options.Authenticate`
  takes only the credential string.
- Port capabilities are HMACs keyed with the static token
  ([capability.go:38-41](../../../internal/portproxy/capability.go#L38-L41), code at `:54-58`). They
  travel in `Authorization` as Basic credentials with the user `ate-env-capability`. The OpenHands
  workspace computes them on the client with the token
  ([workspace.py:135-146](../../../integrations/openhands/src/ate_env_openhands/workspace.py#L135-L146)).
- Code to reuse: `internal/routertls` reloads a credential bundle at each handshake (`Config`,
  [routertls.go:170-207](../../../internal/routertls/routertls.go#L170-L207), `loadBundle` at
  `:306`), and `internal/ate` sends a bearer token from a file on each RPC (`fileTokenCreds`,
  [client.go:290](../../../internal/ate/client.go#L290)).

### Atespace scope

- Each request that names an environment or a template carries an `atespace` field, for example
  `CreateEnvironmentRequest` ([env.proto:249](../../../proto/ateenv/v1alpha/env.proto#L249)).
  Requests with a template resolve one effective atespace with `templateDefaults`: the request's
  `atespace`, else `template.atespace`, else `ate-env`
  ([server.go:348-361](../../../internal/apiservice/server.go#L348-L361)).
- Guest calls name the environment in the `x-env-id` and `x-env-atespace` metadata
  ([server.go:1071-1087](../../../internal/apiservice/server.go#L1071-L1087)). Nothing limits the
  atespace.
- MCP takes the atespace from the `atespace` query parameter and dials the guest with no check
  ([internal/mcp/server.go:83](../../../internal/mcp/server.go#L83), `:99-102`). The handler is
  stateless (`:110`), thus it resolves the server from the URL on every request.
- Two flags limit atespaces for the whole server: `--port-proxy-atespaces`
  ([portproxy.go:686-692](../../../internal/portproxy/portproxy.go#L686-L692)) and
  `--list-environments-atespaces`
  ([server.go:601-603](../../../internal/apiservice/server.go#L601-L603)). Neither knows who the
  caller is.

### Substrate `v1.0.0`

Paths below are relative to the module `go.ate.dev/substrate@v1.0.0`.

- The `servicedns.podcert.ate.dev/identity` signer issues a serving certificate to any pod that a
  Service selects, with the DNS name `<service>.<namespace>.svc`
  (`cmd/podcertcontroller/internal/servicednssigner/servicednssigner.go:139`). It refuses a pod that
  no Service selects yet (`:149`). `ate-env manifest` already trusts its ClusterTrustBundle
  ([manifest.go:74-88](../../../cmd/ate-env/manifest.go#L74-L88)).
- The `podidentity.podcert.ate.dev/identity` signer issues client certificates with one URI SAN,
  `spiffe://cluster.local/ns/<namespace>/sa/<serviceaccount>`
  (`cmd/podcertcontroller/internal/podidentitysigner/podidentitysigner.go:116-119`). `ate-env-api`
  already presents one to the router
  ([routertls.go:60-79](../../../internal/routertls/routertls.go#L60-L79), `:170-207`), and the
  router admits it by exact SPIFFE ID (`cmd/atenet/internal/router/config.go:69-81`).
- `ateapi` authenticates callers the same two ways this plan proposes: a client certificate identity
  first, then JWT providers configured by issuer and audiences
  (`cmd/ateapi/internal/apiauthn/apiauthn.go:117-118`, `cmd/ateapi/main.go:667-688`). Its config
  file has `jwtProviders` with `name`, `issuer`, `audiences`, `certificateAuthorityFile` and
  `discoveryTokenFile` (`internal/apiconfig/authn.go:27-36`). The JWT principal is the token's
  `sub`. The verifier is under `internal/`, thus `ate-env-api` cannot import it.

## The principal model

Each authenticated request carries one principal, a string with the authenticator as its prefix:

| Authenticator                            | Principal                   | Example                                         |
| ---------------------------------------- | --------------------------- | ----------------------------------------------- |
| Static token (`-auth-token-file`)        | `token:static`              | `token:static`                                  |
| Named static token (`-auth-tokens-file`) | `token:<name>`              | `token:alice`                                   |
| Client certificate (mTLS)                | `mtls:<SPIFFE ID>`          | `mtls:spiffe://cluster.local/ns/rl/sa/trainer`  |
| OIDC ID token                            | `oidc:<provider>:<subject>` | `oidc:cluster:system:serviceaccount:rl:trainer` |
| None configured                          | `anonymous`                 | `anonymous`                                     |

- The prefix keeps two authenticators from producing one name. The provider name in the OIDC form
  keeps two issuers apart. Substrate uses the bare subject and rejects two providers with one issuer
  (`apiauthn.go` `ValidateServerConfig`). `ate-env-api` gets the same safety from the name.
- Substrate takes the first URI SAN of a client certificate (`apiauthn.go:153`). `ate-env-api`
  refuses a certificate with more than one, so a principal never depends on SAN order.
- Each CA in `-tls-client-ca-file` can sign each SPIFFE ID. Two CAs in one bundle, such as the
  podidentity bundles of two clusters, give one principal to certificates with one ID (`CA-5`).
  Operators use one bundle per trust domain.
- The principal travels in the request context. The authorization layer reads it, and the server
  span gets it as `enduser.id` (`CA-37`). A5 updates the "Data in server spans" row of the threat
  model.
- `anonymous` applies only on a server with no authenticator: a loopback listener, or
  `-insecure-no-auth`. The policy can name it.

## Order of the pull requests

One change per pull request. Part 1 is in [authentication.md](./authentication.md#pull-requests),
part 2 in [authorization.md](./authorization.md#pull-requests).

```mermaid
flowchart LR
  A1["A1 server TLS and opt-in flags"] --> A2["A2 clients TLS"] --> A3a["A3a manifest --api-tls opt-in"]
  A3a --> I["I1..I3 integrations TLS"] --> A3b["A3b manifest default podcert, e2e on TLS"]
  A1 --> A5["A5 principal and mTLS"] --> A6["A6 OIDC"] --> A7["A7 manifest authn"]
  A3a --> A7
  Z3 --> A7
  A6 --> A8["A8 clients token file"]
  A3b --> A4["A4 refuse plaintext and no-auth"]
  A6 --> A4
  A5 --> Z1["Z1 policy and gRPC"] --> Z2["Z2 MCP and port proxy"] --> Z3["Z3 manifest policy"]
  A7 --> E["E Kind e2e OIDC and policy"]
  Z3 --> E
```

- A1 adds `-insecure-plaintext` and `-insecure-no-auth` as accepted flags that only silence the
  start warnings. Thus the manifest of A3a can render them, and A4 later turns them into
  requirements.
- A5 and A6 refuse `-tls-client-ca-file` and `-oidc-config-file` without `-authz-policy-file`
  (`CA-32`, `CA-33`). Z1 adds that flag and the gRPC check. Until Z2 adds the MCP and port-proxy
  checks, Z1 answers `403` on those two routes to each `mtls:` and `oidc:` principal (`CA-41`). Thus
  the binary serves mTLS and OIDC callers only under a policy, at each pull request. A7 renders the
  client CA and the OIDC config only next to a policy (`CA-34`), thus it follows Z3 and Z1.
- A4 changes the defaults of the binary. It lands one release after A3b, so that a deployment made
  with the manifest has TLS and a token before the binary refuses to start without them.
- `ate-env manifest` renders flags of its own release. The manifest and `--api-image` must come from
  the same release, as today.

## Out of scope

- Authentication between the router and the guest on port 80 (the guest half of gap 3). Substrate
  owns that hop.
- The metrics listener (gap 10).
- A quota or a rate limit per principal (gap 5). The principal makes it possible later.
- Roles inside an atespace (read-only callers). See [authorization.md](./authorization.md).
