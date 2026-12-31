# Plan: per-caller authorization

Status: proposal against `main` at `27f4031`. Part 2 of the [caller-auth plan](./README.md), which
has the findings on `main` and the principal model. It starts after pull request A5 of
[authentication.md](./authentication.md) puts a principal in each request. Rows `CA-7` to `CA-11`,
`CA-18`, `CA-20`, `CA-21`, `CA-28` to `CA-31`, `CA-36` and `CA-38` to `CA-41` of
[acceptance-criteria.md](./acceptance-criteria.md). Issue: #44.

## Goal

Close known gap 2 of the [threat model](../../security/threat-model.md#known-gaps): every caller can
act in every atespace, and guest calls and MCP reach any actor the router serves. An operator binds
principals to atespaces, and `ate-env-api` checks the binding on every RPC, on MCP and on the port
proxy, before it calls the control plane or the router.

## Design

### The policy file

`ate-env-api` gains `-authz-policy-file`. The file is YAML (JSON is valid YAML):

```yaml
bindings:
  - members:
      - oidc:cluster:system:serviceaccount:team-a:trainer
      - mtls:spiffe://cluster.local/ns/team-a/sa/trainer
    atespaces: [team-a]
  - members: [token:static]
    atespaces: [ate-env, team-a, team-b]
```

- A member is a principal of the [principal model](./README.md#the-principal-model), matched
  exactly. `anonymous` is valid, and so is `token:<name>` for a named static token
  ([authentication.md](./authentication.md#named-static-tokens), `CA-48`). An `mtls:` or `oidc:`
  member may end in `*` to match a prefix, for example
  `oidc:cluster:system:serviceaccount:team-a:*`. The `*` is the last character and follows a `:` or
  `/` after `mtls:` or `oidc:`, so `team-a:*` never matches `team-admin`. No other pattern exists.
- An atespace is a DNS label, or `*` for every atespace.
- A principal may act in an atespace when one binding lists both. There is one level of access: a
  bound principal may call every method on that atespace (decision `CA-I`).
- The server validates the file at start: unknown fields, a member without a known prefix, a member
  with an empty body (`mtls:`, `oidc:`), a `*` that is not last or follows no `:` or `/` of the body
  (`mtls:a*b`, `oidc:team-a*`, `oidc:*`), an atespace that is not a DNS label or `*`, an empty
  `members` or `atespaces`, and a file with no bindings each end the process before it serves
  (`CA-7`).
- Each member names a principal that an authenticator returns (`CA-81`). An `mtls:` member is a
  [`CA-5`](./acceptance-criteria.md) SPIFFE ID, or one cut after its trust domain or a path segment
  and followed by `/*`. An `oidc:` member has a provider name of letters, digits, `.`, `-` and `_`,
  and a subject with no control byte. Thus `mtls:spiffe://*` (every trust domain),
  `mtls:spiffe://td` (no path), `mtls:spiffe://TD/a` (upper case), `mtls:spiffe://td:*` and
  `oidc:a b:x` end the process too.

### Default on upgrade

- Without `-authz-policy-file`, the server behaves as today: each principal may act in every
  atespace, within `--port-proxy-atespaces` and `--list-environments-atespaces` (`CA-11`). The
  principal is then `token:static` or `anonymous`, the two that exist on `main`. Existing
  deployments keep working after the upgrade.
- `-tls-client-ca-file` or `-oidc-config-file` without `-authz-policy-file` ends the process at
  start, with an error that names the flags (`CA-32`, `CA-33`). `--api-client-ca=podidentity` trusts
  each pod certificate in the cluster, and a cluster OIDC provider accepts a token from each pod.
  Without a policy, a pod in an unrelated namespace could then delete any environment. No deployment
  on `main` has an `mtls:` or `oidc:` principal, so the refusal breaks none.
- With the file, the policy denies by default. A principal that no binding names gets
  `PermissionDenied` everywhere, also on `GetServerInfo` and `ListPlacementDomains` (`CA-30`). Until
  Z2 checks the policy on MCP and the port proxy, those routes answer `403` to each `mtls:` and
  `oidc:` principal (`CA-41`).
- `--port-proxy-atespaces` and `--list-environments-atespaces` stay as server-wide ceilings. A
  request passes when both the flag and the policy allow its atespace. The policy runs first, so the
  `403` of an unbound principal tells nothing about the flags.

### What each entry point checks

The check runs after authentication and before the handler, so a denied request makes no
control-plane call, no router call and no wake (`CA-28`). It authorizes the one atespace the handler
acts in, computed by the handler's own resolver. Thus the check and the handler cannot disagree.

| Entry point                                                                                                                                                                                  | Atespace checked                                                                                          |
| -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------- |
| `GetEnvironment`, `ListEnvironments`, `SuspendEnvironment`, `DeleteEnvironment`, `SetEnvironmentTimeToLive`, `ForkEnvironment`, `Set`/`GetEnvironmentEgressPolicy`, `CheckEnvironmentEgress` | The request's `atespace`, or `ate-env` when empty. Fork copies stay in that atespace.                     |
| `CreateEnvironment`, `GetImageStatus`, `EnsureImageTemplate`, `WarmImage`                                                                                                                    | `templateDefaults(template, atespace)`: `atespace`, else `template.atespace`, else `ate-env`.             |
| `ListPlacementDomains`                                                                                                                                                                       | `templateDefaults` when `template` or `atespace` is set. Otherwise a principal that one binding names.    |
| `GetServerInfo`                                                                                                                                                                              | None. The principal must be named by one binding, in any atespace.                                        |
| `ProcessService`, `FileSystemService` (all methods)                                                                                                                                          | `envFromContext`: the first `x-env-atespace` value, or `ate-env` when empty.                              |
| MCP `/v1alpha/envs/{id}/mcp`                                                                                                                                                                 | The `atespace` query parameter, or `ate-env` when empty, before the guest dial (`CA-9`).                  |
| Port proxy: header, path and hostname forms                                                                                                                                                  | The target's atespace, after the caller check and before `--port-proxy-atespaces` and any wake (`CA-10`). |
| `GET /healthz`                                                                                                                                                                               | None. No authentication, no principal and no policy check. The body is `ok` only (`CA-36`).               |

- The gRPC check is one interceptor with a table from full method name to a function that returns
  the atespace. A method without an entry is denied. A test lists `grpcServer.GetServiceInfo()` and
  fails when a registered method has no entry, so a new RPC cannot ship unchecked (`CA-8`).
- For a server-streaming method (`WarmImage`, `ReadFile`, `StreamProcessOutput`), the request is
  read through `RecvMsg`. The stream interceptor wraps `RecvMsg` and checks the first message before
  it returns it to the handler, which has made no call before that read. Guest methods read the
  atespace from metadata, so the interceptor checks them before the handler starts.
- With a policy, the check refuses an atespace, or an environment id on a method that carries one
  (`x-env-id` on guest calls), that is not a DNS label. gRPC answers `InvalidArgument` before the
  policy lookup (`CA-31`). MCP answers `400` for its `atespace` parameter or its path `id` (`CA-9`):
  `http.ServeMux` unescapes `%2F` in `r.PathValue("id")`, and the handler keys its servers by
  `atespace + "/" + id` ([internal/mcp/server.go:77](../../../internal/mcp/server.go#L77)). Without
  a policy file the check does not run, as on `main` (`CA-11`).
- `ListPlacementDomains` without a template or atespace returns the worker pools of the whole
  cluster: names, namespaces, selectors, node counts and capacities. They hold no environment data,
  but with mTLS or the cluster's OIDC issuer any pod in the cluster can authenticate. Thus this call
  and `GetServerInfo` need a principal that at least one binding names, in any atespace (`CA-30`).
  The listing also needs the global viewer role in Substrate, which only the operator grants.
- The MCP handler is stateless: it resolves the server from the URL on every request and keeps no
  session across requests. A session id from another principal's request therefore reaches nothing.
  A test holds this (`CA-9`).
- A port capability authenticates as `token:static`
  ([authentication.md](./authentication.md#port-capabilities)), so `token:static` must be bound to
  the target's atespace (`CA-10`). The proxy checks a capability on each use, so removing the
  binding revokes the capabilities for that atespace.
- The time-to-live sweep, rollbacks and `WarmImage` probe deletes run inside the server without a
  caller. The interceptor does not see them.

### Denials

- gRPC answers `PermissionDenied` with the message `principal "<p>" may not use atespace "<a>"`.
  HTTP (MCP, port proxy) answers `403` with the same text. The caller sees its own principal and the
  atespace it asked for, and nothing else of the policy. `GetServerInfo` and `ListPlacementDomains`
  without a template or atespace name no atespace: their message is
  `principal "<p>" is in no binding of the authorization policy`.
- The server logs each denial with the principal, the method or route, and the atespace, at most
  once per second per principal and atespace.

### Reload

- The server checks the file's stat on each request, as `BearerAuth` does, and parses it again when
  it changed. A valid file replaces the policy for the next request (`CA-20`).
- A file that fails to read or to validate after start keeps the last valid policy and logs the
  error once per change (`CA-40`). The last policy was valid, and an empty policy would deny every
  caller after a typo.
- A request that started under the old policy finishes under it. A stream (`StreamProcessOutput`, a
  port-proxy WebSocket) that is open when a binding is removed stays open until it ends (`CA-38`,
  `CA-39`).

### `ate-env manifest`

`--api-authz-policy-file` reads a local file, runs the same validation, and fails without output
when it is invalid. It renders the file into a ConfigMap, mounts the ConfigMap read-only as a
directory, and passes the path (`CA-18`). It uses no `subPath`, because the kubelet never updates a
`subPath` mount. It puts no hash in a pod annotation: the server reloads the file, and the kubelet
updates a mounted ConfigMap within its sync period.

`--list-environments-atespaces` and `--port-proxy-atespaces` still default to `ate-env`, on the
binary and in `ate-env manifest`. An operator who binds principals to other atespaces widens both
flags too, or `ListEnvironments` and the port proxy refuse those atespaces.

## Compatibility and upgrade

- No policy file, with the static token or no authenticator: no change (`CA-11`).
- mTLS and OIDC need a policy file from the start (`CA-32`, `CA-33`). They are new, so no deployment
  breaks.
- An operator who adds a policy lists `token:static` with the atespaces today's callers use, then
  moves callers to mTLS or OIDC principals and narrows the bindings.
- Clients need no change. `PermissionDenied` already maps to `ErrPermissionDenied` in the Go client
  (`clients/go/errors.go`) and to `PermissionDeniedError` in the Python client.

## Security

Threat-model rows this part changes:

- Boundary 1, "One caller acts on the environments of another caller": the policy, per principal.
- Boundary 1, "Reach beyond the environments of ate-env": guest calls and MCP limited to the bound
  atespaces.
- "Listing environments", "Forking an environment", "A time to live on an environment": "one shared
  token and no list of allowed atespaces for this RPC" becomes the policy.
- Boundary 3, "Code in an environment attacks the node or other environments": its note that
  `Set`/`GetEnvironmentEgressPolicy` serve each token holder on each environment (no per-caller
  authorization, known gap 2) becomes the policy.
- Known gap 2: rewritten.

What stays open:

- Inside an allowed atespace, a principal reaches every environment, including actors that ate-env
  did not create and environments of other principals bound to the same atespace. The atespace is
  the unit of isolation.
- `token:static` is one principal for every holder of the token. Named static tokens give each
  holder its own (`CA-48`).
- A binding with `*` restores today's reach for its members.
- Without a policy file, `token:static` or `anonymous` reads the server info and the worker pools of
  the whole cluster, as on `main`.
- A stream that is open when its binding is removed stays open until it ends (`CA-38`, `CA-39`). To
  end such streams, the operator restarts `ate-env-api`. A pod that shuts down waits up to 20 s for
  its open gRPC and HTTP streams and then closes them (`AE-41`). A port-proxy WebSocket ends when
  the process exits, at most about 25 s after `SIGTERM`.
- An OIDC token stays valid until its `exp`, because the server verifies it offline. Removing the
  principal's bindings denies its next request. Against a stolen token, the operator also keeps
  token lifetimes short, for example a projected ServiceAccount token's `expirationSeconds`.

## Alternatives

- **Roles per atespace (viewer, editor).** Closer to Substrate's access policies. RL jobs need to
  create and run, and no caller has asked for read-only access. One level is enough for gap 2, and a
  `role` field can come later without changing the meaning of a binding without one.
- **Owner per environment** (the creator's principal stored with the environment). Finer, but it
  needs the environment store on every deployment, and fleets share warm environments across
  principals. Atespaces already exist in Substrate and in every request.
- **Substrate access policies on behalf of the caller.** `ate-env-api` calls Substrate under its own
  identity, and Substrate does not see the caller. A search of `api/ateapi/v1/ateapi.proto` at
  `v1.0.0` finds no call that lets one principal act for another. Guest calls, MCP and the port
  proxy go to the router, which checks only `ate-env-api`'s certificate, so they would stay
  unchecked anyway.
- **Default-deny without a file on upgrade.** Safer, but it breaks every deployment that does not
  write a policy on the day of the upgrade. Open question 2 asks when to flip it. mTLS and OIDC have
  no deployment on `main`, thus they need a file from the start.

## Decisions

Proposed, to be decided in the review:

- **CA-I:** One level of access per atespace.
- **CA-J:** Without a policy file, each principal may use every atespace (today's behavior). The
  principal is then `token:static` or `anonymous`, because `-tls-client-ca-file` and
  `-oidc-config-file` refuse to start without a file. With a file, the policy denies by default, and
  `GetServerInfo` and `ListPlacementDomains` without a template or atespace need a principal that
  one binding names.
- **CA-K:** The server-wide atespace flags stay and intersect with the policy.
- **CA-L:** Every gRPC method has an entry in the check table, and a missing entry denies. Each
  entry reuses the handler's atespace resolver.
- **CA-M:** The policy reloads on change. An invalid file keeps the last valid policy.
- **CA-N:** A `v1` port capability is authorized as `token:static` on every use. A `v2` capability
  is authorized as the principal it carries (`CA-63`,
  [port-capabilities.md](./port-capabilities.md)).

## Testing

- Unit tests in `internal/apiservice` call each method through the interceptor chain with a
  principal in the context and `fakecontrol`, and assert `PermissionDenied` and zero control-plane
  calls for an unbound atespace.
- MCP and port-proxy tests run in `internal/mcp`, `internal/portproxy` and `cmd/ate-env-api` with a
  fake router, and assert `403` before any dial or wake.
- `CA-21` deploys a policy in the Kind E2E job that binds a test pod's OIDC principal to one
  atespace, and checks that a create in another atespace gets `PermissionDenied`. The job's last
  phase redeploys `ate-env-api` over TLS with the OIDC provider, the policy, and `--network-policy`
  with `--network-policy-kube-api` for the cluster API server endpoints. The checks of `MH-13` run
  before it.

## Pull requests

One change per pull request, after A5:

1. **Z1** `-authz-policy-file`, validation, reload, the gRPC interceptor and its table, `/healthz`
   without a credential, and a `403` on MCP and the port proxy for each `mtls:` and `oidc:`
   principal (`CA-7`, `CA-8`, `CA-11`, `CA-20`, `CA-28` to `CA-31`, `CA-36`, `CA-38`, `CA-40`,
   `CA-41`). Without that `403`, a certificate or token that no binding names would reach MCP and
   the port proxy between Z1 and Z2. Threat model: Boundary 1 rows for gRPC, the listing, fork and
   time-to-live sections, and the egress-policy note of Boundary 3's "Code in an environment attacks
   the node or other environments".
2. **Z2** MCP and the port proxy, including capabilities (`CA-9`, `CA-10`, `CA-39`). The policy
   check replaces Z1's `403` for `mtls:` and `oidc:` principals. Threat model: "Reach beyond" and
   known gap 2.
3. **Z3** Manifest `--api-authz-policy-file` and deployment docs (`CA-18`).
4. **E** Kind e2e for OIDC and the policy (`CA-21`). Depends on Z3 and A7.

## Open questions

1. Is one level of access per atespace enough for the first version, or is a read-only role needed
   now?
2. Should a later release require a policy file (default-deny without one), with the manifest
   rendering a binding for `token:static` on the atespaces it grants, or stay default-allow?
3. Prefix members (`...:team-a:*`): keep them, or require exact principals only?
