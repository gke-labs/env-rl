# Plan: per-principal port capabilities

Status: proposal against `main` at `ca74b24f` and Substrate `v1.1.0`. Part 3 of the
[caller-auth plan](./README.md). It answers open question 3 of
[authentication.md](./authentication.md#open-questions). Rows `CA-60` to `CA-78` of
[acceptance-criteria.md](./acceptance-criteria.md). Decisions `CA-T` to `CA-Z` are proposals until
the review. P1 is implemented by #327, P2 by #329, P3 by #330, P4 by #328, P5 by #340 and P6 by
#331. Issue: #44, the item "Per-principal port capabilities".

## Goal

- CUJ 1: As an RL job with an OIDC token or a pod certificate, I should be able to open the event
  WebSocket of an OpenHands conversation through the port proxy, without the static token.
- CUJ 2: As an operator with a policy, I should be able to bind the principal of each capability
  user to its own atespaces, as I do for its gRPC calls.
- CUJ 3: As an operator, I should be able to revoke the capabilities of one principal by changing
  the policy, and all capabilities by rotating one server key.

## Findings on `main`

### The capability today

- A capability is `v1.<expiry>.<mac>`: the hex HMAC-SHA256 of the atespace, the environment id, the
  port and the expiry, keyed with the static token
  ([capability.go:38-46](../../../internal/portproxy/capability.go#L38-L46), MAC at `:54-59`). It
  expires at most seven days ahead (`MaxCapabilityTTL`, `:50`, checked at `:85`).
- `VerifyCapability` accepts only the canonical text and returns one error for every cause
  (`:71-94`).
- The proxy reads a capability from Basic `Authorization` with the user `ate-env-capability`, only
  on a WebSocket upgrade, only as the request's single `Authorization` credential, and never
  forwards it ([capability.go:96-136](../../../internal/portproxy/capability.go#L96-L136),
  [portproxy.go:721-750](../../../internal/portproxy/portproxy.go#L721-L750)). A capability next to
  a client certificate gets `401` (`CA-14`).
- `Options.AuthenticateCapability` takes the capability and the target and returns a principal
  ([portproxy.go:201-207](../../../internal/portproxy/portproxy.go#L201-L207)). `Options.Authorize`
  then checks that principal on the target's atespace on each request (`:213-218`). Thus the proxy
  already authorizes whatever principal the capability check returns.
- `Authenticator.CheckCapability` refuses every capability without `-auth-token-file` and returns
  `token:static` for a valid one ([auth.go:386-398](../../../internal/apiservice/auth.go#L386-L398),
  `BearerAuth.CheckCapability` at `:148-161`). `main.go` wires it in `portProxyOptions`
  ([main.go:891](../../../cmd/ate-env-api/main.go#L891)). `CA-10`, `CA-49` and decision `CA-N` fix
  this behavior.
- Revocation today: removing the `token:static` binding of an atespace revokes every capability for
  it on the next request (`CA-10`). An open WebSocket stays open (`CA-39`). A token rotation revokes
  all capabilities. Nothing revokes the capabilities of one caller, because all of them are
  `token:static`.
- The threat model says a leaked capability opens WebSocket handshakes to its port until it expires,
  and that it binds the atespace, the id and the port. An environment created again with the same id
  accepts the old capability ([threat-model.md:78](../../security/threat-model.md), "Unauthenticated
  use of the API").

### Who computes capabilities

- Only the OpenHands workspace. `port_capability()` computes a v1 capability from a bearer token
  ([workspace.py:231-242](../../../integrations/openhands/src/ate_env_openhands/workspace.py#L231-L242)).
  `_set_host()` reads the active bearer token source (`api_token`, `api_token_file`, or
  `SUBSTRATE_ENV_AUTH_TOKEN*` via `resolve_auth_token_source`, `:954-970`) and puts the capability
  in the URL user info of `host`, and `renew_ws_capability()` makes a new one (`:1051-1075`). The
  SDK's `RemoteConversation` opens the event WebSocket with `websockets.connect(ws_url)`: no
  headers, no TLS context, and the query string dropped
  ([README.md:671-698](../../../integrations/openhands/README.md#limits)).
- The workspace refuses any active bearer token source together with `SUBSTRATE_ENV_TLS_CLIENT_CERT`
  (`CA-14`,
  [workspace.py:959-963](../../../integrations/openhands/src/ate_env_openhands/workspace.py#L959-L963)).
  The event WebSocket presents no client certificate. Thus a `RemoteConversation` needs a bearer
  token source, and the README says so (`:704-706`).
- An OIDC caller that passes its ID token via a bearer token source passes REST requests, but its v1
  capability is keyed with the ID token and fails verification. An mTLS caller has no bearer token.
  Thus neither can open the event WebSocket.
- E2B and NeMo Gym send the caller credential in `X-Env-Authorization` on each port-proxy request
  ([\_settings.py:218](../../../integrations/e2b/src/ate_env_e2b/_settings.py#L218),
  [provider.py:996](../../../integrations/nemo-gym/src/nemo_gym_substrate/provider.py#L996)), or
  present a client certificate. They are authorized as their own principal today and need no
  capability. uni-agent and Harbor do not use the port proxy. The Go and Python SDKs have no
  port-proxy client: Python offers only `tls_context_from_env`. Only the end-to-end tests compute a
  capability ([e2e_test.go:1608](../../../clients/go/e2e_test.go#L1608),
  [test_full_stack.py:197](../../../clients/python/tests/e2e/test_full_stack.py#L197)).

### Server shape

- The static token is a file read again when its stat changes
  ([auth.go:79-105](../../../internal/apiservice/auth.go#L79-L105)). The manifest mounts its Secret
  as a directory without `subPath` ([manifest.go:2077-2092](../../../cmd/ate-env/manifest.go#L2077))
  and `ate-env manifest auth-secret` prints a new one (`:1070-1090`).
- `--api-replicas` sets the replica count (default 1, `:968`). The replicas share no state. Each
  replica must verify a capability that another replica minted.
- Each gRPC method needs an `authzRules` entry, else it is denied
  ([authz.go:528-531](../../../internal/apiservice/authz.go#L528-L531), `CA-8`).
- `GetServerInfo` lists optional features that clients check
  ([serverinfo.go:33-41](../../../internal/apiservice/serverinfo.go#L33-L41)).
- Named static tokens (`-auth-tokens-file`, #224, rows `CA-44` to `CA-49`; the manifest's
  `--auth-tokens-secret` in #326, `CA-50`) give each named caller a `token:<name>` principal. #224
  leaves capabilities keyed with the static token and authorized as `token:static` (`CA-49`). This
  plan's `token:<name>` row (`CA-71`) builds on it.

## Design

### The mint RPC

`EnvironmentService` gains `MintPortCapability`:

```proto
// Returns a port capability for one environment port, bound to the caller's
// principal. The port proxy accepts it on WebSocket upgrades to that port
// until expire_time, and authorizes each use as that principal.
rpc MintPortCapability(MintPortCapabilityRequest) returns (MintPortCapabilityResponse);

message MintPortCapabilityRequest {
  string id = 1;        // environment id, required, a DNS label
  string atespace = 2;  // defaults to "ate-env"
  int32 port = 3;       // 1 to 65535
  google.protobuf.Duration time_to_live = 4;  // unset or zero: one hour; whole seconds, 60 to 604500
}

message MintPortCapabilityResponse {
  string capability = 1;  // the value after "ate-env-capability:" in the URL user info
  google.protobuf.Timestamp expire_time = 2;
}
```

- The `authzRules` entry is `requestAtespace`, as `GetEnvironment`. A principal that is not bound to
  the atespace gets `PermissionDenied` and no capability (`CA-61`).
- The expiry is the call's time in whole seconds plus `time_to_live` (`CA-60`). The largest
  `time_to_live` is 604500 seconds, seven days less five minutes, as the OpenHands workspace allows.
  The margin keeps a replica whose clock runs behind from refusing a fresh capability (`CA-62`).
- `time_to_live` is whole seconds. A value with a fraction of a second (`nanos` not zero), or one of
  1 to 59 seconds, gets `InvalidArgument` (`CA-62`). The capability carries its expiry in whole
  seconds and the proxy refuses an expiry that is not in the future
  ([capability.go:85](../../../internal/portproxy/capability.go#L85)), thus the 60-second minimum
  leaves at least 59 seconds after the truncation of the call's time, and no TTL is rounded in
  silence.
- A principal longer than 1024 bytes gets `FailedPrecondition`, which bounds the URL user info.
  SPIFFE IDs can reach 2048 bytes.
- The handler makes no control-plane call and no router call. It does not check that the environment
  exists, as the v1 capability does not (decision `CA-V`, open question 2).
- An atespace outside `--port-proxy-atespaces`, or a server whose port proxy is off
  (`-atenet-connect` empty, [main.go:211](../../../cmd/ate-env-api/main.go#L211)), gets
  `FailedPrecondition` after the policy check. The proxy would refuse every use, and the caller
  learns it at once (`CA-72`).
- The caller's principal is the one its credential gives: `token:static`, `token:<name>`,
  `mtls:<SPIFFE ID>` or `oidc:<provider>:<sub>`. The key file needs an authenticator, thus the
  minting server never sees `anonymous`. For a `token:` principal the server binds the capability to
  the bearer token that authenticated the `MintPortCapability` call (not a re-read of the token file
  inside the handler, so a concurrent reload cannot bind a caller of the old token to the new token;
  see the v2 format).
- Without `-port-capability-key-file` the RPC answers `FailedPrecondition` with a message that names
  the flag. With it, `GetServerInfo` lists the feature `port_capability_mint` (`CA-68`).
- The server never logs a minted capability, and no span attribute carries it (`CA-77`).
- MCP and the `ate-env` CLI get no mint. MCP clients set headers, and a CLI user has the credential.

### The v2 format

```text
v2.<expiry>.<key id>.<principal>.<mac>
mac = hex HMAC-SHA256(key[key id],
  "ate-env port capability v2\n" + key id + "\n" + principal + "\n" +
  atespace + "\n" + id + "\n" + port + "\n" + expiry + "\n" + token binding)
```

- `<token binding>` is the hex SHA-256 of the bearer token that authenticated the
  `MintPortCapability` call for `token:static` and `token:<name>`, and empty for `mtls:` and
  `oidc:`. It is never in the capability text. Verification computes it from the token the server
  currently holds for that principal (`-auth-token-file` for `token:static`, or that name's token in
  `-auth-tokens-file` for `token:<name>`), thus a rotation of the static token, or a new value for a
  named token under the same name, revokes every v2 capability minted under the old token, as a
  rotation revokes every v1 capability today ([threat-model.md:78](../../security/threat-model.md))
  (`CA-78`, decision `CA-Z`). `CA-45` already compares named tokens by their SHA-256.

- `<principal>` is the principal in unpadded base64url. A principal holds `:` and `/`, which the URL
  user info cannot carry. base64url has no `:`, `@`, `/` or `.`.
- `<key id>` is 1 to 32 bytes of `[a-z0-9-]`.
- The version string separates the two MAC inputs. A v1 MAC never verifies as v2, even when a key
  equals the static token (`CA-64`).
- Verification keeps the v1 rules: one canonical text, one error for every cause, an expiry in the
  future and at most `MaxCapabilityTTL` ahead, and a constant-time compare. It returns the
  principal. The principal decodes with `base64.RawURLEncoding.Strict()` and must encode back to the
  same text, so non-zero trailing bits fail (`CA-64`).
- The principal travels in clear: whoever sees the URL sees the SPIFFE ID or the OIDC subject.
  Neither is a credential (open question 1).

### The server key

- `-port-capability-key-file` names a YAML file. The manifest mounts it as `keys.yaml` of the
  Secret, at `/var/run/secrets/ate-env-port-capability/keys.yaml`:

  ```yaml
  keys:
    - id: k2
      secret: <standard base64 with padding, at least 32 random bytes>
    - id: k1
      secret: <standard base64 with padding>
  ```

- The first key signs new capabilities. Each listed key verifies (`CA-66`). The file is checked at
  start: a missing, unreadable or zero-byte file, a file without the `keys` field, unknown fields, a
  duplicate id, an id outside the charset, a secret that is not standard base64 with padding or is
  shorter than 32 bytes each end the process (`CA-65`).
- The flag needs an authenticator (`-auth-token-file`, `-auth-tokens-file`, `-tls-client-ca-file` or
  `-oidc-config-file`). With `-insecure-no-auth` alone the binary refuses to start, because the
  proxy checks no capability there.
- The server stats the file on each mint and each v2 check, as `BearerAuth` does, and parses it
  again when it changed. A file that fails to read or to validate after start keeps the last valid
  keys and logs once per change, as the policy does (`CA-40`, `CA-67`).
- An explicit empty list (`keys: []`) is valid at start and on reload: the server then holds no key,
  every v2 capability gets `401`, and `MintPortCapability` answers `FailedPrecondition` that names
  the empty key file, until a key is added (`CA-65`, `CA-67`). At start the server logs a warning
  that names the file. `GetServerInfo` still lists `port_capability_mint` while the flag is set
  (`CA-68`), so the feature list does not change on a reload and the OpenHands workspace raises the
  mint error instead of falling back to v1 (`CA-74`). A zero-byte file or a file without the `keys`
  field stays invalid, so a truncated or mistyped file still fails at start.
- On reload this matches `CA-46`, where a changed named tokens file with no token revokes every
  token. At start it differs from `CA-44`, where a named tokens file with no token ends the process.
  The named tokens file is an authenticator: with no token, the server would serve none of those
  callers. The key file only signs and verifies capabilities: with no key, the server refuses every
  v2 use and keeps serving gRPC, MCP, v1 capabilities and `X-Env-Authorization`. Thus an empty list
  fails closed, and the removal of the only key (below) survives a restart, a node drain, a rollout
  or a scale-up instead of stopping each new replica and with it the whole API.
- Every replica mounts the same Secret, thus every replica verifies what another minted. The kubelet
  updates a mounted Secret within its sync period, so replicas see a change at different times.
  Rotation takes three edits:
  1. Append the new key. Every replica verifies with it once the kubelet syncs.
  2. Move it first. Replicas sign with it.
  3. After the longest TTL in use, remove the old key. Its capabilities then get `401`.

  Each step is `kubectl edit secret` on `keys.yaml`, or a new Secret applied over the old one. The
  deployment docs give the recipe.

- Removing a key at once revokes every capability it signed, on the next request, also when it is
  the only key in the file. This is the emergency revocation (CUJ 3). With one key, as
  `ate-env manifest port-capability-secret` prints, the operator can remove it and leave `keys: []`,
  which stops all v2 use and minting, also on replicas that start later. New OpenHands conversations
  then fail with the mint error until a key is added (`CA-74`). Replacing the key with a new one
  instead revokes the same capabilities and lets callers mint again at once.

### Use at the port proxy

`Authenticator.CheckCapability` dispatches on the version (`CA-63`, `CA-64`, `CA-69` to `CA-71`):

- `v1.`: unchanged. With `-auth-token-file` it verifies against the static token and returns
  `token:static` (`CA-10`). Without it, `401`.
- `v2.`: without the key file, `401`. With it, verify against the keys, then check that the server
  could still authenticate the principal it carries:
  - `token:static` needs `-auth-token-file`, and the token binding of its current content (`CA-78`).
  - `token:<name>` needs the name in the named tokens file (`-auth-tokens-file`, #224), read again
    on change, and the token binding of that name's current token. Removing a name, or giving it a
    new token, thus revokes its capabilities (`CA-71`, `CA-78`).
  - `mtls:` needs `-tls-client-ca-file`.
  - `oidc:<provider>:` needs that provider in `-oidc-config-file`.
  - `anonymous` and any other prefix get `401`.
- The proxy then calls `Authorize` with that principal on the target's atespace, on each request,
  before `--port-proxy-atespaces`, any wake and any dial, as `CA-10` does today. Removing the
  principal's binding denies its next upgrade with `403`. An open WebSocket stays open, as `CA-39`
  holds for `token:static` (decision `CA-W`).
- All other proxy rules stay: WebSocket upgrades only, the single-credential rule, the refusal next
  to a client certificate (`CA-14`), never forwarded, and the three target forms (`PP-9`).
  `X-Env-Authorization` still wins over a capability
  ([portproxy.go:739-745](../../../internal/portproxy/portproxy.go#L739-L745)): the header
  authenticates the request and the capability is dropped (`CA-64`). The proxy drops a capability
  before `checkForwarded`, thus the checks of `CA-13` and `CA-35` never see it.
- A capability does not outlive the expiry it carries. It may outlive the caller's credential, for
  example a one-hour ServiceAccount token (decision `CA-X`, open question 3).

### Clients

- **Go** (`clients/go`):
  `(*Client).MintPortCapability(ctx, atespace, id string, port int, ttl time.Duration) (capability string, expiry time.Time, err error)`.
- **Python** (`ate_env_rl.Client`):
  `async mint_port_capability(id, port, *, atespace=..., ttl: float | timedelta | None = None)`
  (seconds as a `float` or a `timedelta`, sent in the protobuf `Duration` as given without rounding,
  mapping a server `InvalidArgument` such as fractional seconds or 1 to 59 s to its existing error)
  returning `PortCapability(capability, expire_time)`, and
  `Env.mint_port_capability(port, ttl: float | timedelta | None = None)`.
- One parity test runs both against the same fake server and checks the request fields, the default
  TTL and the error mapping (`CA-73`). The [parity matrix](../go-client-parity/parity-matrix.md)
  gets the row.
- **OpenHands** (`CA-74`): `_set_host()`, `renew_ws_capability()` and `resume()` call
  `mint_port_capability` when the server lists `port_capability_mint`. This works for each active
  bearer token source (`api_token`, `api_token_file`, or `SUBSTRATE_ENV_AUTH_TOKEN*`, including a
  static, named, or OIDC token) and with `SUBSTRATE_ENV_TLS_CLIENT_CERT` and no bearer token source.
  When a bearer token file rotates, `renew_ws_capability()` and `resume()` mint again against the
  current token (`CA-78`). When `GetServerInfo` lists `port_capability_mint` and
  `MintPortCapability` answers `FailedPrecondition` or `Unimplemented`, the workspace raises that
  error rather than falling back to `v1`. On an older server that does not list the feature, the
  workspace computes a v1 capability from the active bearer token source as today, and
  `SUBSTRATE_ENV_TLS_CLIENT_CERT` without a bearer token source puts no capability in `host`.
  `ws_capability_ttl` becomes the requested TTL, rounded up to whole seconds. A value of 59 seconds
  or less gets the server's `InvalidArgument`, which the workspace raises. `port_capability()` stays
  for WebSocket clients outside the SDK, and the README names the mint call as the replacement.
- E2B, NeMo Gym, uni-agent and Harbor need no change (see the findings).

### `ate-env manifest`

- `--api-port-capability-secret <name>` mounts that Secret read-only as a directory, without
  `subPath`, so a rotation reaches the pod, and passes `-port-capability-key-file` (`CA-75`).
- `ate-env manifest port-capability-secret` prints a Secret whose `keys.yaml` holds one key of 32
  random bytes, as `auth-secret` does.
- The flag with `--insecure-no-auth` fails with no output. The default is off in this plan (open
  question 4).

## Compatibility and upgrade

| Deployment                                      | After this plan                                                                                                                                                                       |
| ----------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| No key file                                     | As today: v1 as `token:static`, `MintPortCapability` answers `FailedPrecondition`.                                                                                                    |
| Key file, static token                          | v1 as `token:static` and v2 as the minting principal.                                                                                                                                 |
| Key file, mTLS or OIDC only                     | v2 only. A v1 capability gets `401`, as today without `-auth-token-file`.                                                                                                             |
| OpenHands workspace, new server with a key file | Mints v2. Works with OIDC and mTLS callers.                                                                                                                                           |
| OpenHands workspace, server without the feature | Computes v1 from each active bearer token source, as today.                                                                                                                           |
| Older OpenHands workspace, new server           | Computes v1 from each active bearer token source, as today.                                                                                                                           |
| Rollout with the key file and a new image       | Replicas on the old image refuse v2 until the rollout ends.                                                                                                                           |
| Rollback to an image without v2                 | Each v2 capability gets `401`. `renew_ws_capability()` and `resume()` then compute v1 for a static bearer token source only; OIDC and mTLS callers have no fallback after a rollback. |

- v1 stays accepted. A v1 capability can only come from a holder of the static token, who already
  acts as `token:static`, thus v1 widens nothing that the policy does not bind. The deprecation path
  is the static token's: v1 goes when a release drops `-auth-token-file` (decision `CA-Y`, open
  question 5).
- `ate-env manifest` and `--api-image` come from one release, as today.
- `GetServerInfo` answers per replica. Thus an operator first rolls out the new image, then adds
  `--api-port-capability-secret` in a second rollout. The new pods start with the Secret mounted, so
  no replica that lists the feature lacks the keys. A workspace that minted against a new replica
  during the second rollout can land on an old one and get `401`. It reattaches after
  `renew_ws_capability()`. If `GetServerInfo` hits a new replica and `MintPortCapability` hits an
  old one (or one without the key file) and answers `Unimplemented` or `FailedPrecondition`, the
  workspace raises the error with no silent v1 fallback, just as it does not fall back to v1 on a
  `401` (the SDK owns the WebSocket).

## Security

Threat-model rows this part changes, in the pull request that changes the behavior:

- Boundary 1, "Unauthenticated use of the API": the v2 capability, the key file, and the principal
  check at use (P1).
- Boundary 1, "One caller acts on the environments of another caller": a capability is authorized as
  the principal that minted it (P1). Known gap 2's "port capabilities, authorized as `token:static`"
  becomes "as the minting principal, or `token:static` for v1".
- OpenHands, "The workspace exposes the caller token to the agent-server or a log": the event
  WebSocket carries a minted capability (P5).

New risks:

- A reader of the key Secret can mint a capability for any principal, on WebSocket upgrades only. It
  gets no gRPC or MCP access. With a static token, a reader of Secrets in that namespace already
  reads the token. In an mTLS-only or OIDC-only deployment the key is the only shared secret, and it
  impersonates every principal on the port proxy. The deployment docs say to limit `get` on Secrets
  in the namespace, and to remove a leaked key at once (step 3 of the rotation without waiting).
- A stolen credential mints capabilities that outlive it. A one-hour ID token can mint a capability
  for nearly seven days, for any id in each bound atespace, including ids not created yet. Removing
  the principal's bindings revokes them. For a stolen static or named token, the token rotation
  revokes them too, because of the token binding (`CA-78`). Removing the OIDC provider or turning
  off `-tls-client-ca-file` and a restart revokes all of one prefix (`-oidc-config-file` is read
  once at start, [main.go:233](../../../cmd/ate-env-api/main.go#L233), and `-tls-client-ca-file` is
  a flag). A change to the CA bundle or a deleted ServiceAccount revokes nothing (open question 3).
- A leaked v2 capability acts as its principal on one port until it expires, as v1 does for
  `token:static`. It also names the principal.
- Stateless verification has no per-capability revocation. The levers are the expiry, the policy,
  the principal's authenticator, and the key (open question 6).

## Alternatives

- **Let the client compute v2 from its own credential.** An mTLS caller has no shared secret, and an
  ID token is not a secret the server can key an HMAC with: anyone who sees the token's signature
  can compute the MAC.
- **Put the ID token in the URL user info.** It is a credential for every RPC of `ate-env-api`, and
  URLs land in logs. A capability names one port.
- **Present the client certificate on the WebSocket.** The OpenHands SDK passes no TLS context to
  `websockets.connect`, thus it presents none.
- **A capability store (random id, server-side record).** Gives per-capability revocation, but needs
  shared state across replicas, which `ate-env-api` does not have.
- **Asymmetric signatures (ES256 JWT).** Lets a third party verify, which nobody needs, and makes
  the capability longer than the URL user info should carry.
- **Derive the key from the static token.** mTLS and OIDC deployments may have no static token.
- **Keep `token:` capabilities valid across a token rotation.** The operator would then have to
  rotate the capability key with each token, which also revokes every other principal's
  capabilities. The token binding keeps today's rule: a token rotation revokes the capabilities of
  that token only.

## Decisions

Proposed, to be decided in the review:

- **CA-T:** A server RPC mints the capability, authorized by the policy on the target's atespace.
- **CA-U:** v2 is an HMAC with a server key from a file with ordered keys: the first signs, all
  verify. The file reloads on change. An explicit empty `keys` list is valid at start and on reload
  and refuses every v2 use, so removing the only key revokes without stopping a replica.
- **CA-V:** Minting makes no control-plane call and does not check that the environment exists.
- **CA-W:** The principal is authorized on each use, and an open WebSocket outlives a binding
  removal, as `CA-39`.
- **CA-X:** The expiry bound stays seven days and does not depend on the caller's credential.
- **CA-Y:** v1 stays accepted as `token:static` while `-auth-token-file` exists.
- **CA-Z:** A v2 capability passes only while the server could still authenticate its principal's
  prefix (and name, for `token:<name>` and `oidc:<provider>`), and, for a `token:` principal, only
  while the token it was minted under is current.

## Testing

- `internal/portproxy`: v2 round trip, each refusal (target, expiry, key id, principal bytes,
  canonical text), and a rapid property that a changed byte never verifies. P1's tests sign with the
  `internal/portproxy` helper, because the mint RPC comes in P2.
- `internal/apiservice`: the key file loader (start checks, including `keys: []`, a zero-byte file
  and a missing `keys` field, reload, a bad file after start), the mint handler with `fakecontrol`
  asserting zero control-plane calls, and the dispatch in `CheckCapability`.
- `cmd/ate-env-api`: through `main` with a policy, as `TestCA10CapabilityAuthorizedAsStaticToken`
  does today: sign (P1) or mint (P2) as an `mtls:` and an `oidc:` principal, open a WebSocket,
  remove the binding, check the next upgrade gets `403` and the open one stays.
- Clients: Go and Python unit tests against a fake server, and the parity test.
- OpenHands: the workspace tests with a fake server that lists the feature, and one without it.
- `CA-76` runs in the Kind E2E job, in the phase that already deploys OIDC and a policy (`CA-21`).

## Pull requests

One change per pull request:

1. **P1** Accept v2 at the port proxy: the format in `internal/portproxy` with the token binding,
   the key file and `-port-capability-key-file`, the dispatch and principal check in
   `CheckCapability` for every principal form, `token:<name>` included (`CA-63` to `CA-67`, `CA-69`
   to `CA-71`, `CA-78`), update `CA-10` and decision `CA-N` to specify a v1 capability (`CA-63`
   covers v2, and `CA-69` replaces the old v1-only rule alongside the key file), update `CA-49` the
   same way (a v1 capability stays keyed with the static token, and `CA-71` covers v2 for
   `token:<name>`), and update the `-authz-policy-file` help text
   ([main.go:234](../../../cmd/ate-env-api/main.go#L234), which says "port capabilities authorized
   as `token:static` on each use") and the `-auth-tokens-file` help text (`:229`, "port capabilities
   stay keyed with that token"). Threat model: Boundary 1 rows and known gap 2. Depends on nothing:
   named static tokens (#224) are on `main`.
2. **P2** `MintPortCapability`, its `authzRules` entry, the `port_capability_mint` feature, and the
   generated Python protos (`CA-60` to `CA-62`, `CA-68`, `CA-72`, `CA-77`). Depends on P1.
3. **P3** Go and Python client methods and the parity test (`CA-73`). Depends on P2.
4. **P4** Manifest `--api-port-capability-secret` and `port-capability-secret` (`CA-75`). Depends on
   P1.
5. **P5** OpenHands mints through the client for every active bearer token source (`api_token`,
   `api_token_file`, or `SUBSTRATE_ENV_AUTH_TOKEN*` fallback) and for
   `SUBSTRATE_ENV_TLS_CLIENT_CERT` without a bearer source, with the v1 fallback using the same
   bearer source only on a server without the feature (`CA-74`). Because `CA-78` revokes the old
   capability after a token file rotation, `renew_ws_capability()` and `resume()` mint again against
   the current bearer source as they compute a fresh v1 capability today. Updates
   `integrations/openhands/README.md` for the 60-second `ws_capability_ttl` minimum on v2 and
   replaces the "per-principal capabilities are tracked in #221" note (`README.md:683`), and updates
   `integrations/openhands/tests/test_workspace.py:468` and `:549` (which pass
   `ws_capability_ttl=1`, valid on v1 and an error on v2). Threat model: the OpenHands row. Depends
   on P3.
6. **P6** Kind e2e (`CA-76`). Depends on P2, P3 and P4.

```mermaid
flowchart LR
  P1["P1 accept v2"] --> P2["P2 mint RPC"] --> P3["P3 Go and Python"] --> P5["P5 OpenHands"]
  P1 --> P4["P4 manifest secret"]
  P2 --> P6["P6 Kind e2e"]
  P3 --> P6
  P4 --> P6
```

## Open questions

1. The principal travels in clear in the URL. Seal it (AES-GCM with the same key) so a leaked URL
   names no identity, at the cost of a longer and opaque capability?
2. Should `MintPortCapability` check that the environment exists (one control-plane read per mint),
   or stay as cheap as the v1 computation (proposed)?
3. Should the expiry be capped at the caller's credential expiry (the ID token's `exp`), or should a
   server flag (`-port-capability-max-ttl`) set a bound below seven days? The first forces OpenHands
   to renew every hour with projected ServiceAccount tokens, while a conversation keeps the host it
   opened with. The plan proposes neither for now.
4. Should `ate-env manifest` render a key Secret by default, in a later release, so OpenHands works
   with OIDC and mTLS without a flag? It needs the Secret to exist before the deploy, as the token
   does.
5. Deprecate v1 earlier, with a server flag that refuses it, or keep it until the static token goes
   (proposed)?
6. Is per-capability revocation needed (a deny list in the key file), or are the expiry, the policy
   and the key enough (proposed)?
