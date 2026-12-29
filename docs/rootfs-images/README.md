# Running rootfs images on ate-env

Any OCI image can run as an ate-env environment without being rebuilt. The
`ate-env-guest` daemon that serves exec and file operations is mounted into the
image's container as a read-only image volume and started from there, so the
image's filesystem, interpreters and tools are exactly what was published.

This page is the how-to. The reasoning behind it is in [DESIGN.md](DESIGN.md).

## How it works

An ActorTemplate normally names one container image, and for ate-env that image
has been the guest itself. A *rootfs-image template* splits the two things a
container sources:

```
rootfs   = the image you name, unmodified, pinned by digest
process  = /ate/ko-app/ate-env-guest, from a second image mounted read-only at /ate
```

Substrate materializes both at actor start. Everything else about the template
(worker selector, snapshot settings, resources, readiness probe)
is the same as for a guest-image template, and `CreateEnvironment` can also
pass per-environment `worker_selector` labels (`--worker-selector`) that narrow
the base template's pool selection via logical AND and persist across wakes.
The guest behaves identically: the environment's `shell`, process and file APIs,
MCP, and suspend and resume all work unchanged.

## Prerequisites

- A Substrate control plane whose ActorTemplate API supports image volumes
  (`volumes[].image`). Every supported release does.
- Images pinned by digest (`repo@sha256:...`), both the rootfs image and the
  guest. Substrate requires this because a changed image invalidates snapshots.
- Worker nodes that can pull the rootfs image's registry.
- A base template registered with `ate-env manifest template` (the quickstart
  in the root README and the deployment guide do this). Its guest image is the one injected.

What the rootfs image needs:

- A `sh` for `Env.shell()` and for the `shell` MCP tool. Images without one
  (distroless) still work for `start_process` with absolute binaries and for
  file transfer.
- Port 80 free inside the sandbox: the guest listens there and the readiness
  probe hits `/readyz` on it.
- Nothing else. The guest is a static binary and runs as the image's default
  user; a writable workspace is wherever `--workspace` points (the guest's
  default is `/`).

## Option A: register a rootfs-image template up front

Good for a fixed set of images, or when you want the template to carry its own
name, resources or workspace.

```bash
ate-env manifest template --template py312 \
  --rootfs-image     docker.io/library/python@sha256:<digest> \
  --guest-image    <registry>/ate-env-guest@sha256:<digest> \
  --workspace      /workspace | kubectl-ate create actor-template -f -

ate-env create job1 --template py312
```

`--rootfs-image` makes the rootfs image the container and the guest an image
volume; `--workspace` is passed to the guest as `-workspace` in either mode. The
printed template is plain YAML you can edit before registering it (resources,
worker selector). The sandbox class is the worker pool's, not the template's.

## Option B: create from an image on demand

Good when the set of images is open-ended or chosen by a caller, as in RL and
evaluation harnesses.

```bash
ate-env create py1 --rootfs-image docker.io/library/python@sha256:<digest>
```

```python
env = await client.create("py1", rootfs_image="docker.io/library/python@sha256:<digest>")
(await env.info()).template.name   # "default-template-<12 hex of the digest>"
```

```go
_, err := client.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
    Id:          "py1",
    RootfsImage: "docker.io/library/python@sha256:<digest>",
})
```

What happens on the server:

1. The request's template (default `default-template`) is the **base**. It must
   exist in the environment's atespace.
2. `ate-env-api` looks for a template named `<base>-<first 12 hex digits of the
   digest>` next to the base. If it exists and runs an image with the same
   `@sha256:...` digest, even under another repository path, it is reused as is,
   keeping the existing template's image reference. If its golden snapshot
   failed and no active environment uses it, a request naming the same digest
   from another repository (without tag or digest) that has not already failed
   within the 10-minute backoff (shared across replicas when `--environment-store=configmaps` is
   enabled, or per replica otherwise) recreates it at once under the requested reference. If Substrate has marked the derived template for
   deletion (`delete_time` set), the server waits up to 30 s for it to go away
   or be replaced, then creates or reuses it, or returns `Unavailable` naming
   the template.
3. Otherwise the server derives it from the base and creates it: same worker
   selector, snapshot and sandbox settings, env and readiness; the rootfs image as
   the container; the base's guest image as a volume at `/ate`; the command
   re-rooted to `/ate/ko-app/ate-env-guest`.
4. The environment is created from the derived template, which the response and
   `GetEnvironment` report.

The first environment on an image pays the image pull and a cold boot while the
template's golden snapshot bakes in the background; later ones restore from the
golden. Concurrent first creates on the same image are safe: whichever wins
creates the template, the others reuse it.

Templates created this way are visible like any other:

```bash
kubectl-ate get actor-template --atespace ate-env
```

A fresh template shows `Failed` in that listing for a few seconds while its
golden bakes, then `Ready`. Environments can be created in the meantime. The API
answers the same question per image: `ate-env image-status <image>` reports the
derived template and `golden: none|pending|ready|failed`, and `--ensure` creates
the template without creating an environment, so a job can start the bakes for
its whole image set up front and wait for `ready` before it measures first boots.

## A second runtime

The same mechanism carries more runtimes. `--layer` mounts another image,
`--sidecar` has the guest start a process from it, and `--sidecar-readyz`
folds its readiness into the actor's. See [RUNTIMES.md](RUNTIMES.md) and the
runnable example in [`examples/runtime-layers`](../../examples/runtime-layers).

## Errors

| Error | Meaning |
|---|---|
| `InvalidArgument: image ... is not pinned by digest` | Pass `repo@sha256:<64 hex>`; tags are rejected before anything is created |
| `FailedPrecondition: base actor template ... not found` | Register the base in the environment's atespace first (`ate-env manifest template`) |
| `FailedPrecondition: actor template ... exists but runs ...` | The derived name is taken by a template whose image has a different digest; delete it or use another base name |
| `Unavailable: derived template ... is being deleted; try again` | Substrate marked the derived template for deletion (`delete_time` set), or the template GC sweep held a fresh `gc=deleting` mark on it, and it stayed past 30 s. Retry once the delete finishes, or run `kubectl-ate delete actor-template` if a delete stopped partway |
| `FailedPrecondition: derived template ... could not be deleted after 5 tries` | The template GC sweep marked the template's record `gc=failed` after 5 counted delete refusals or 60 s timeouts; delete the template with `kubectl-ate delete actor-template` or delete its `ate-env-tmpl.<atespace>.<template>` ConfigMap |
| `ResourceExhausted: atespace ... has ... derived templates` | The atespace reached `--derived-templates-per-atespace` (no `ate-env-start-failure` trailer); enable `--template-gc-idle`, delete unused derived templates with `kubectl-ate delete actor-template`, or raise the limit |
| `InvalidArgument: ... cannot re-root command ...` | The base's command is not an absolute path to the guest (a shell wrapper); fix the base template |
| `InvalidArgument: base template ... overlaps the guest mount` or `... the guest must be mounted at` | Another volume is mounted at or under `/ate`, or the base mounts the guest somewhere other than once at `/ate`; fix the base template |
| `InvalidArgument: base template ... does not start the guest from its mount` or `... has no command` | The base mounts the guest at `/ate` but its command is not `/ate/ko-app/ate-env-guest ...` (for example `/ko-app/ate-env-guest`, a shell, or none); fix the base template |
| Environment never serves, derived template stays `Failed` | The rootfs image could not be pulled or does not start the guest (port 80 taken, no exec permission); check the worker pod logs |

## Cleanup and limits

- Derived templates are not deleted when environments are. They are small
  control-plane records plus one golden snapshot in object storage each; remove
  them with `kubectl-ate delete actor-template` when an image is retired. Set
  `--derived-templates-per-atespace=N` on `ate-env-api` (or
  `ate-env manifest --api-derived-templates-per-atespace=N`) to enforce a soft
  per-atespace cap on new derived templates (default `0`, no limit; cached 10 s
  per atespace). Set `--template-gc-idle=D` (at least `1h`, with
  `--environment-store=configmaps`, or
  `ate-env manifest --environment-metadata --api-template-gc-idle=D`) to sweep unused derived
  templates and their golden actors and tags automatically, with `--template-gc-failed-idle`
  (default `1h`, at least `20m`) for failed or stuck bakes and `--template-gc-dry-run` to log
  and count without deleting; see [deployment.md](../deployment.md) for
  permissions, rollout, and sizing notes.
- Bumping the guest means a new base template (templates are immutable), and a
  new base name yields new derived names. Existing derived templates keep the
  guest they were built with.
- Resources and base worker selector come from the base, and the sandbox from the
  worker pool. `CreateEnvironment` also accepts optional `worker_selector`
  labels (`ate-env create --worker-selector key=value`, Python
  `worker_selector={...}` or `FleetConfig(node_selector=..., placement=...)`,
  or Go `WorkerSelector`) matched by exact equality: Substrate ANDs them with the
  base template's selector and stores them on `Actor.worker_selector`, so
  per-environment selectors narrow the base template's pool selection and
  persist across wakes. A rootfs image that needs more compute or
  a disjoint pool still needs its own template (Option A) or a second base.
- The rootfs image's existence is not checked at create time. A bad reference is
  reported by the actor failing to start, not by `CreateEnvironment`.
