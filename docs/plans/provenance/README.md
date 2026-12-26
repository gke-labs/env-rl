# Plan: provenance of an environment

Status: proposal against `main` at `518f5272`. The criteria are rows `PV-1` to `PV-21` of
[acceptance-criteria.md](./acceptance-criteria.md). Issue: #307.

## Goal

A caller reads one record that says what an environment started from, and for a fork copy where it
came from, so that an RL or eval run can be reproduced and audited.

- CUJ 1: As a trainer author, I should be able to read the rootfs digest, guest image and initial
  egress policy digest of an environment in one call, so that I can record them with a rollout.
- CUJ 2: As an eval harness, I should be able to read the source environment and snapshot tag of a
  fork copy after the fork response is gone and after the tag is deleted, so that I can link a copy
  back to its source.
- CUJ 3: As a caller comparing runs, I should be able to compare one immutable digest, so that I can
  tell whether two environments started from the same inputs.

## Background

Today a caller collects these facts from several places: `CreateEnvironmentRequest.rootfs_image`,
the derived template name (`<base>-<digest:12>`), the base template's guest image volume,
`GetEnvironmentEgressPolicy`, and `ForkEnvironmentResponse.source_tag`, which only the forking
caller sees. Fork copies start with empty labels.

Substrate persists immutable `Actor.source_tag` and `Tag.source_actor`, so `source_tag` survives a
server restart without a store. However, `proto/ateenv/v1alpha/env.proto` instructs callers to
delete the tag once every copy has suspended or been deleted, after which `Tag.source_actor` cannot
be read. Substrate also keeps only the current egress policy. Substrate `v1.1.0` has `ListTags` and
`ListActorTemplates`, but egress policies have no list RPC, so reading the policy during
`ListEnvironments` costs one RPC per item, and a tag read fails once the caller deletes the tag.

## Design

### Message

Add an optional read-only `Provenance` message on `Environment`:

- `rootfs_image_digest`: canonical `sha256:<64-lowercase-hex>` digest of `Containers[0].Image` on
  the resolved `ActorTemplate`, or `""` when `rootfs_image` was omitted and the base template's
  container image is not pinned by digest. Using the digest matches `getOrCreateImageTemplate`,
  which reuses a derived template across repository aliases with the same digest.
- `guest_image`: image reference of the `GuestVolumeName` image volume on the resolved
  `ActorTemplate`, or `Containers[0].Image` when the template mounts no guest volume.
  `cmd/ate-env-guest` embeds no version flag, so the template's guest image reference is the
  non-waking guest identifier.
- `egress_policy_digest`: create-time (or fork-time) digest of the effective egress policy, as
  `"sha256:<64-lowercase-hex>"` over the sorted canonical `(protocol, hostname, port)` pair set
  matching `sameEgressAccess` (`internal/apiservice/egresspolicy.go`). It is never `""`. Since #289,
  `CreateEnvironment` (`internal/apiservice/server.go`) and `ForkEnvironment`
  (`internal/apiservice/fork.go`) skip `CreateActorEgressPolicy` whenever the resolved policy has no
  rules, and `GetEnvironmentEgressPolicy` returns an empty deny-all policy when no Substrate row
  exists. A fork therefore reads `ate.ErrNotFound` both for a source created without a policy and
  for one created with an empty policy. One rule covers both, and matches what the environment
  enforces: the digest is taken over the rules the environment ends up with. No policy, an omitted
  `egress_policy` with no server default, an explicit empty policy (`Rules: []`), an empty server
  default, a legacy 0-rule row, and `ate.ErrNotFound` on the fork's read of the source policy all
  give the digest of the empty pair set, `"sha256:" + hex(sha256("ate-env-egress-v1\n"))`. When
  `CreateEnvironmentRequest.egress_policy` is omitted and `s.DefaultEgressPolicy != nil`, the
  effective policy is `s.DefaultEgressPolicy` (`internal/apiservice/server.go`). On a fork, the
  source policy read is converted with `envEgressPolicy` before hashing. Later
  `SetEnvironmentEgressPolicy` calls do not change `egress_policy_digest` or `digest`.
- Egress pair encoding: the digest is `"sha256:" + hex(sha256(bytes))`, where `bytes` is
  `"ate-env-egress-v1\n"` followed by one line per distinct pair,
  `<len>:<protocol><len>:<hostname><len>:<port>\n`, with each `<len>` the decimal UTF-8 byte length
  of the value after it. `<protocol>` is `http`, `https` or `tls_passthrough` (the `EgressRule`
  oneof field name). `<hostname>` is the hostname as accepted by `checkEgressHostnames`. `<port>` is
  the decimal port number without leading zeros (`80` and `443` for an omitted `Ports` on `http` and
  `https`), or the fixed token `*` for `Ports.all`. Lines are sorted by byte order. The encoding
  does not depend on the internal `egressPortKey` type, so server versions produce the same bytes
  for the same policy.
- `source_environment`: for a fork copy, the immediate source environment ID at fork time (`""` for
  non-forked environments). Identifies the source by ID only and does not track later ID reuse after
  deletion. A chained fork (`A -> B -> C`) records `B`.
- `source_tag`: for a fork copy, `ForkEnvironmentResponse.source_tag` (`""` for non-forked
  environments).
- Fork copies: `rootfs_image_digest` and `guest_image` are copied from the source's store record at
  fork time, not read from the template, because a copy resumes from the source's snapshot and an
  operator can register a base template again under the same name with a new guest image. The fork
  reads that record from the store informer (`Store.Get`). On an informer miss, a UID mismatch, or a
  same-UID informer entry with no `provenance` key, it calls `Store.Read` once for the fork, before
  `acquireForkPrep`. The last case covers an informer entry that still shows only a TTL while the
  API server already has provenance. `Store.Read` reads the API server with the existing `list` verb
  (`internal/envstore/envstore.go`), as `SetEnvironmentTimeToLive` already does on an informer miss
  or UID mismatch. `rootfs_image_digest` and `guest_image` are `""` only when the record used for
  the copy finds no matching provenance: no record, a record whose `uid` is not the source actor's
  uid, or a record with no `provenance` key (created with labels or a TTL while provenance was off,
  or created before provenance was on). The copy's record is still written with lineage and
  `egress_policy_digest`. If `Store.Read` fails, the fork fails with `Unavailable` and writes no
  copy provenance.
- `digest`: `"v1:" + hex(sha256(canonical_bytes))`, where `canonical_bytes` is
  `"ate-env-provenance-v1\n"` followed by length-prefixed UTF-8 lines `<name>=<byte_len>:<value>\n`
  in fixed order: `template_atespace`, `template_name` (both read from `Environment.template`,
  avoiding a duplicate template field on `Provenance`), `rootfs_image_digest`, `guest_image`,
  `egress_policy_digest`, `source_environment`, and `source_tag`. `rootfs_image_digest` and
  `egress_policy_digest` after `sha256:`, and `digest` after `v1:`, all use 64 lowercase hex
  characters.
- Storage key: provenance is stored as JSON in the `provenance` data key of the environment's
  `envstore` ConfigMap, next to `uid`, `labels` and `expire_time`. `Store.object` rebuilds
  `ConfigMap.Data` from the record, so every write path (including `SetEnvironmentTimeToLive` and
  `deleteExpired`) carries the stored provenance through unchanged, whether or not
  `--environment-provenance` is set on that replica.

### Digest stability

`v1:` hashes those seven fields in that fixed order. Future server versions that add fields to
`Provenance` keep `v1:` digests identical for unchanged environments; incorporating a new field
requires a new scheme prefix (`v2:`).

The planned `CreateEnvironmentRequest.source_snapshot` and `ForkEnvironmentRequest.source_snapshot`
(`docs/plans/ate-env-api/snapshots.md`, #202) are not covered by `PV-1` to `PV-21`. An environment
created or forked from a snapshot would need its own rule for `rootfs_image_digest`, `guest_image`
and lineage, to be specified when that plan lands.

### Storage and feature gate

Provenance is stored in `internal/envstore` alongside `labels` and `expire_time` (keyed by
`(atespace, id)` and checked against `actor.metadata.uid`), written at `CreateEnvironment` and
`ForkEnvironment` time.

Provenance is opt-in with a new boolean flag `--environment-provenance` (default off). The server
refuses to start when the flag is set and `--environment-store` is empty. "Provenance on" means
`s.Store != nil` and the flag set. This keeps the met criterion `EM-3`
(`docs/plans/ate-env-api/acceptance-criteria.md`: no store object for an environment with no labels
and no time to live) and its tests `TestNoTimeToLiveMakesNoKubernetesCall` and
`TestNoLabelsMakesNoKubernetesCall` intact by default. With provenance on, `EM-3` does not apply:
every `CreateEnvironment` writes one store object, and every `ForkEnvironment` writes one store
object per copy (up to 64). A create with `rootfs_image` omitted makes one additional
`GetActorTemplate` call to read the base template; a create with `rootfs_image` set reuses the
derived template that `ensureImageTemplate` already resolved and makes no additional call (that
resolution itself makes 2 to 3 `GetActorTemplate` calls on a cache miss or race, and more during a
recreate or `delete_time` wait, `TG-8`, #355). With provenance on, `DeleteEnvironment` also deletes
the environment's store object, and `SweepOrphans` lists store objects every 30 s. PR 2 states this
exception in `docs/plans/ate-env-api/acceptance-criteria.md` and `environment-metadata.md`, and
updates the `--environment-store` help text (`cmd/ate-env-api/main.go`).

- **Provenance on:** `GetServerInfoResponse.features` lists `"provenance"`. `CreateEnvironment`,
  `ForkEnvironment`, and `SetEnvironmentTimeToLive` return the written provenance directly without
  waiting for the informer. `GetEnvironment` and `ListEnvironments` read provenance from the store
  informer (`withMetadata`, and `attachRecord` on the `label_selector` path of `ListEnvironments`),
  adding zero Substrate control-plane RPCs and zero router calls. On `GetEnvironment` and
  `ListEnvironments`, during informer lag, on UID mismatch after ID reuse, or for environments
  created before provenance was on, `Environment.provenance` is unset (`nil`). A matching record
  with no `provenance` key returns `Environment.provenance` unset (`nil`) on `GetEnvironment`,
  `ListEnvironments`, and `SetEnvironmentTimeToLive`, not an empty `Provenance`. On partial failure
  during `ForkEnvironment`, the rollback of `AE-13` and `AE-19` removes the copy actors that the
  failed call owns, with their store records, and `forkPrep.release` deletes the fork tag only when
  the last holder leaves and no copy needs it.
- **Failures on create:** with `rootfs_image == ""`, the provenance `GetActorTemplate` of the base
  template runs after `CreateActor`, because `CreateActor` has already failed for a missing
  template. If that read fails, or the provenance store write fails, the create rolls back like
  `writeCreateMetadata` (`internal/apiservice/timetolive.go`): it deletes the actor with
  `DeleteWithUID` and returns `Unavailable` when the delete succeeds, and returns `Internal`,
  leaving the environment in place, when the delete fails or the actor has no uid. When a template
  that disappeared between `CreateActor` and the read meets a successful rollback,
  `FailedPrecondition` takes precedence over `Unavailable`, as a missing base template does
  elsewhere in `CreateEnvironment`; when that rollback fails or the actor has no uid, the create
  returns `Internal` and leaves the environment in place.
- **Failures on fork (`PV-9`):** a failed provenance store write for a copy fails the fork and runs
  the rollback of `AE-13` and `AE-19`, including the ownership claims of coalesced forks (#312), and
  returns `toGRPCError(err)` of the store write (`internal/apiservice/server.go`): the store error's
  own gRPC code when it carries one, and `Internal` otherwise, as a failed copy already does on
  `main`. When several copies fail, the fork returns the first copy error in request order, as
  `AE-19` does. The rollback removes only the copy actors that the failed call owns, by uid, as
  `AE-13` decides for coalesced siblings, and deletes each such copy's store record. `Store.Put`
  returns only `error`, so the rollback reads the copy's store object first and deletes it only when
  its `uid` is the copy actor's uid, using the object's Kubernetes UID and resource version that
  `Store.Delete` requires. `forkPrep.release` deletes the fork tag only when the last holder leaves
  and no copy needs it, so a coalesced sibling that succeeded keeps its actors, their records, and
  the shared tag, whose deletion would make that sibling's suspended copies unrecoverable. A store
  record left behind after its actor is deleted is a leaked ConfigMap that `SweepOrphans` removes;
  it alone does not keep the fork tag.
- **Provenance off on an existing record:** with `--environment-store=configmaps` and
  `--environment-provenance` unset, an environment whose ConfigMap carries provenance still returns
  `Environment.provenance` unset, and later writes keep the stored provenance (see Storage key).
- **Rolling upgrade:** `Store.object` in a replica from before PR 2 rebuilds `ConfigMap.Data`
  without `provenance`. Enable `--environment-provenance` only after every `ate-env-api` replica
  runs PR 2 or later; otherwise an older replica's `SetEnvironmentTimeToLive` or `deleteExpired`
  wipes stored provenance.
- `ate-env manifest` does not gain `--environment-provenance` in PR 2; that is a follow-up.
- **Provenance off (default: `--environment-store` empty, or `--environment-provenance` unset):**
  `GetServerInfoResponse.features` does not list `"provenance"`, `Environment.provenance` is unset
  (`nil`) on all responses, and no provenance is written.

### Access control and threat model

Authorization in `internal/apiservice/authz.go` is per atespace, not per method: a bound principal
may call every method on an atespace it is bound to (decision `CA-I`,
`docs/plans/caller-auth/authorization.md`). Provenance therefore adds no new reader within an
atespace. PR 2 documents these exposures in `docs/security/threat-model.md`:

- Provenance fields are stored in plaintext in the environment's ConfigMap, readable by anything
  that can read ConfigMaps in the namespace, across all atespaces. Turning provenance on waives
  `EM-3`, so environments that would have had no store object now have one.
- Each environment with provenance on gets a store object, and each replica's informer holds it in
  memory, up to 64 more ConfigMaps per `ForkEnvironment` call.
- `egress_policy_digest` keeps the create-time policy after later `SetEnvironmentEgressPolicy`
  calls, and `source_tag` keeps the fork tag name after the tag is deleted.

## Pull requests

1. These acceptance criteria.
2. Proto field, `--environment-provenance` flag, `envstore` persistence (preserving the `provenance`
   key on every write), `internal/apiservice` implementation with tests named by criterion,
   `docs/api.md`, `docs/glossary.md`, `docs/security/threat-model.md`, the `EM-3` exception in
   `docs/plans/ate-env-api`, and `CHANGELOG.md`.
3. `clients/go` and `clients/python` (`ate_env_rl`) support with client tests named by criterion.
