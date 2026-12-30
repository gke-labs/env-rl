# Plan: Docker Compose tasks without a Docker daemon

Status: proposal, 2026-12-30, checked against `main` at `2909c2f9`, Substrate `v1.1.0` and Harbor
`0.25.0` (the version in `uv.lock`). The criteria are rows `HC-1` to `HC-43` of
[acceptance-criteria.md](./acceptance-criteria.md). Decisions `HC-A` to `HC-I` are proposals until
the review. Issue: #46 (track 2). The spike in [Gate](#gate-the-spike-hc-b) comes before each code
pull request of this plan.

## Goal

A Harbor task with a `docker-compose.yaml` runs on ate-env as one environment. Each Compose service
is one container of that environment. No Docker daemon runs in the rollout, on the worker node, or
on the machine that starts the job.

In this plan a **sidecar** is a Compose service other than `main`, as in Harbor. It is not the
process that `ate-env manifest template --sidecar` starts beside the guest in the one container.

- CUJ 1: As a researcher, I should be able to run a Harbor dataset whose tasks have sidecar services
  (a database, a target web server, a tool server), so that I do not move the dataset to another
  backend.
- CUJ 2: As a trainer, I should keep golden snapshots, suspend and resume, and the density of one
  actor per rollout for these tasks.
- CUJ 3: As an operator, I should run these tasks with no privileged pod and no container engine in
  a sandbox.
- CUJ 4: As a researcher, I should learn before the job starts which tasks of a dataset can run, and
  the reason for each task that cannot.

## Non-goals

- A container engine inside the sandbox (Docker in Docker). Issue #46 track 3 owns it.
- One environment per service on a private network. Actors cannot reach each other directly
  (Substrate `docs/security/security.md`; `docs/security/identity.md`, Actor → Actor). Tasks that
  need separate networks per service stay on another backend (issue #46 track 1, #237).
- `privileged`, the Docker socket, devices and GPUs.
- Compose support in the NeMo Gym, OpenHands and E2B integrations. They can reuse the server and
  guest parts later.
- A build service inside the cluster.

## Background

### What happens today

- The provider refuses a Compose task before start
  (`integrations/harbor/src/ate_env_harbor/environment.py`, `_validate_definition`, criterion
  `HB-20`). The message is "Docker Compose tasks are not supported on ate-env; an actor runs one
  container".
- `CreateEnvironmentRequest.rootfs_image` names one image by digest
  (`proto/ateenv/v1alpha/env.proto`). `DeriveImageTemplate` copies the base template and changes
  `Containers[0]` only (`internal/apiservice/imagetemplate.go`).
- The guest is a static binary on a read-only volume at `/ate`. It is the command of the one
  container, and it listens on port 80. The image's `ENTRYPOINT` and `CMD` do not run.
- A Dockerfile task is built with `docker buildx build` or `gcloud builds submit`
  (`integrations/harbor/src/ate_env_harbor/images.py`). Both modes call
  `docker buildx imagetools inspect` to resolve a tag (`HB-9`, `HB-10`).

### What Substrate offers

Checked in `go.ate.dev/substrate v1.1.0`.

- An actor template accepts up to 10 containers. Each has its own image, command, environment,
  mounts, security context and limits (`api/ateapi/v1/ateapi.proto`).
- Each container has its own root filesystem, `/dev/shm` (64 MiB) and `/tmp`. A `durableDir` volume
  can be mounted into more than one container (`docs/reference/sandbox-classes.md`,
  `docs/reference/glossary.md`).
- A snapshot, a suspend and a resume cover the whole actor.
- The microVM class enforces limits per container. gVisor accepts them and enforces the actor total
  only (`docs/reference/sandbox-classes.md`).
- An actor reaches the network through the egress gateway only. The DNS relay answers the hostnames
  of the egress policy and `NXDOMAIN` for the rest (`docs/guides/egress-traffic.md`).
- Admission refuses `SYS_ADMIN`, `NET_RAW`, `MKNOD` and `SYS_PTRACE`
  (`docs/reference/api-guide.md`). There is no `privileged` switch.

### What the benchmarks use

Issue #46 lists the blocked Harbor datasets: firebench, tau3, cybergym, cybench, terminal-bench-4
and both orca-bench variants. The multi-service tasks are in security suites, in tasks with a tool
server and in web stack suites. Terminal-Bench 2.0 has no Compose task.

A pattern count on 2026-12-21 found these approximate shares. The classifier of pull request 2 gives
the exact numbers.

| Suite                                | Multi-service | Features that occur                                                 |
| ------------------------------------ | ------------- | ------------------------------------------------------------------- |
| Terminal-Bench 1 (`original-tasks/`) | 12 of 241     | `build`, `depends_on`, `healthcheck`, `ports`; no `privileged`      |
| Cybench (the `inspect_evals` port)   | 23 of 39      | an agent and target services, `internal: true`                      |
| `inspect_evals` (all `compose.yaml`) | 47 of 144     | `internal`, `depends_on`, `healthcheck`, `shm_size`, `network_mode` |

### Prior art

- `verifiers` `v0.5.2` (2026-12-21) parses Compose in Python and runs one VM per service on a
  private network. It runs on Prime sandboxes only.
- Harbor's `gke` environment runs Compose in one privileged pod with a Docker daemon.
- `vladkol/harbor-gke-ext` `v0.1.0` runs the services as containers of one pod, and it moves a task
  to a Docker daemon when the pod shape does not fit.
- `inspect_k8s_sandbox` `v0.14.0` runs one pod per service with Cilium policies. It does not build
  images, and it has no `depends_on`.
- The Harbor integration of `kubernetes-sigs/agent-sandbox` `v1.0.15` refuses Compose tasks.

No option combines a daemonless path with snapshots and warm starts. This plan takes the pod shape
of the third option and keeps the properties of an actor.

## Design

### One actor, one container per service (HC-A)

The environment of a Compose task is one actor. The Harbor service `main` is the container that the
agent and the verifier use. Each other service is one more container of the same actor.

The containers share one network namespace, as the containers of a pod do. Each container keeps its
own root filesystem, environment and process tree. One snapshot covers all services, thus a resume
or a fork gives a consistent set.

Issue #46 already rejects the two other shapes. One environment per service has no direct network
path: a call between actors goes through the egress gateway and an app frontend that authorizes it,
and a Compose service expects a plain socket. One merged container gives the agent the files and the
environment of each service.

### Gate: the spike (HC-B)

The spike of issue #46 comes first. It uses hand-written templates on a GKE cluster, with one
terminal-bench-4 task that has a sidecar and one cybench task. It answers these questions for gVisor
and for the microVM class:

1. Can a process in `main`, as root, read a sidecar's environment or files (`/proc/<pid>/environ`,
   `/proc/<pid>/root`, signals, a shared PID namespace)? Can it read the memory of the guest in
   `main` after `PR_SET_DUMPABLE` is 0 (`HC-E`)?
2. Do the containers share `localhost`, and can `main` open a port of a sidecar?
3. Do the golden snapshot, a suspend and a resume keep each container's processes and files?
4. Which container limits does each class enforce?
5. Can the guest listen on a port other than 80, and can the ingress of the actor reach a port of a
   service guest directly (see `HC-E`)?
6. Do the `/etc/hosts` file and the change of user of `HC-D` work in an image with a non-root
   `USER`, and does the file survive the golden snapshot and a resume?

The result goes on issue #46. It decides `HC-B`:

- If both classes keep the containers apart, a Compose task runs on each pool.
- If gVisor does not, a Compose task needs a class template on a microVM pool. The provider refuses
  the task on a gVisor template and names the reason.
- If no class does, this plan stops, and the tasks stay on track 1.

### The Compose subset and the classifier (HC-C)

The provider parses `environment/docker-compose.yaml` in Python. It does not call the `docker`
binary. It places each task in one of two groups: runs, or refused with one reason per key. There is
no fallback to a Docker daemon.

Harbor `0.25.0` also accepts Compose files on the job (`--extra-docker-compose`) and merges them
after the task file. The provider refuses a task when `extra_docker_compose_paths` is not empty, and
the reason names the files. A merge is a later step (open question 8).

| Compose key                                                                              | Handling                                                                                              |
| ---------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| `image`, `build`                                                                         | An image by digest. A `build` is built in the prepare step (`HC-H`).                                  |
| `command`, `entrypoint`, `working_dir`, `environment`                                    | Passed to the service. A missing value comes from the image configuration in the registry.            |
| `env_file`                                                                               | Read when the file is in the task directory. Refused otherwise.                                       |
| `depends_on` with `service_started`, `service_healthy`, `service_completed_successfully` | The start order (`HC-F`).                                                                             |
| `healthcheck`                                                                            | Run by the service's guest (`HC-F`). `disable: true` removes it.                                      |
| Service names, `hostname`, `networks.<n>.aliases`                                        | Names that resolve to `127.0.0.1` in each container (`HC-D`).                                         |
| One network, or more networks that each hold all services                                | One shared namespace. `internal: true` on all of them sends a deny-all egress policy (`HC-G`).        |
| `network_mode: service:<name>`                                                           | No effect: the namespace is shared already.                                                           |
| `ports`, `expose`                                                                        | Not published. The provider uses them to find a port that two services declare, and refuses the task. |
| Named volumes, also shared by services                                                   | A `durableDir` volume, mounted in each service that names it.                                         |
| A bind mount of a path in the task directory                                             | Copied into the container before the service starts (`HC-F`). Changes do not go back.                 |
| `cap_add`                                                                                | Passed when Substrate can add the capability. Refused otherwise.                                      |
| `deploy.resources.limits`, `cpus`, `mem_limit`                                           | Container limits. The actor size is the sum.                                                          |
| `user`                                                                                   | Passed to the service. `main` keeps the rule of `HB-16`.                                              |
| `tty`, `stdin_open`, `restart`, `container_name`, `profiles` (default only)              | Ignored, with one log line per key.                                                                   |

Refused, each with a reason that names the key: `privileged`, a Docker socket mount, `devices`,
`network_mode: host` or `none`, networks that separate services, `ipam` and fixed addresses, a bind
mount from outside the task directory, `ulimits`, `pid`, `ipc`, `shm_size` above 64 MiB, `secrets`
and `configs` (from a file also), `deploy.replicas` above 1, GPUs, more than 10 services with
`main`, a service that declares port 80 or a port of the service guests (`HC-E`), and each key that
this table does not name.

The keys of `main` have their own rules, because the guest is the command of `main` and no
`StartService` call reaches it:

| Key of `main`                                      | Handling                                                                                                                                                        |
| -------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `command`                                          | A command that only keeps the container alive (`sleep infinity`, `tail -f /dev/null`, also in `sh -c`) is ignored, with a log line. Another command is refused. |
| `entrypoint`                                       | The same rule. The `ENTRYPOINT` and `CMD` of the image do not run, as today.                                                                                    |
| `environment`, `env_file`, `working_dir`, `user`   | Applied to each `exec`, as `HB-15` and `HB-16` do for the values of the task.                                                                                   |
| `healthcheck`                                      | Ignored, with a log line. The guest's `/readyz` decides when `main` is ready.                                                                                   |
| `depends_on`                                       | `start()` returns after each dependency meets its condition.                                                                                                    |
| `depends_on: main` in a sidecar, `service_started` | Met when `main` is ready.                                                                                                                                       |
| `depends_on: main` in a sidecar, other conditions  | Refused.                                                                                                                                                        |

`python -m ate_env_harbor.compose check <dataset path>` prints one line per task with the group and
the reasons, and the totals. It needs no cluster.

### Names and ports (HC-D)

Each container gets an `/etc/hosts` file that maps each service name, `hostname` and alias to
`127.0.0.1`. The DNS relay does not know these names, thus the file is the only source.

Substrate `v1.1.0` has no field for host aliases. It writes `/etc/hosts` as root with mode `0644`,
and runs the container as the `USER` of the image. A guest in an image with a non-root `USER` thus
cannot add the names. `securityContext.runAsUser` solves this: `ate-env-api` starts the guest as
`0:0`, and the guest changes the user after the write.

- In a sidecar the guest stays root. It starts the service command as the Compose `user`, or as the
  `USER` of the image. It resolves a name and its groups from `/etc/passwd` and `/etc/group` of the
  image.
- In `main` the guest writes the file at its start, before it listens. It then changes to the `USER`
  of the image for good, thus `HB-16` does not change. The create names this user, and only a `main`
  with a non-root `USER` needs it.
- The change of user needs `SETUID` and `SETGID`. Substrate does not grant them by default, and it
  can add them. After the change the effective set is empty, but a setuid-root program in the image
  can gain the two capabilities.

The entrypoint of an official database image often starts as root, changes the owner of its data
directory and then drops to its own user (`postgres` does this with `gosu`). It needs more than the
default set of Substrate (`AUDIT_WRITE`, `KILL`, `NET_BIND_SERVICE`). A sidecar thus also gets
`CHOWN`, `DAC_OVERRIDE` and `FOWNER`, which Docker grants by default and Substrate can add.

Two limits follow from the shared namespace, and the README states them:

- Two services cannot listen on the same port. The classifier refuses the declared cases. An
  undeclared case fails when the second service starts, and the start error names both services.
- A client that compares the address of a peer sees `127.0.0.1` for each service.

### The guest in each container (HC-E)

The guest volume is mounted in each container, and the guest is the command of each container.

- In `main` the guest serves the API of today.
- In each sidecar the guest runs in service mode. It gets the bind mount files, starts the service
  command, runs the health check, keeps the output, and reports the state.
- Harbor needs more calls on a sidecar (see `HC-I`): run a command, read a file or a directory, and
  stop. The service guest serves them. It has no PTY and no port forward.
- The service guests listen on `127.0.0.1`, on the ports 19080 to 19088 in the order of the entries.
  The range is below the default range of Linux for outgoing connections. The classifier refuses a
  service that declares one of these ports. The guests bind before a service command starts, thus an
  undeclared use of the port fails in the service, and the start error names the port.
- The guest in `main` forwards a service call from `ate-env-api` to the port of the service guest.

#### The service calls

A new gRPC service, `ServiceContainerService` in `proto/ateenv/v1alpha/guest.proto`, has the calls
below. `ate-env-api` serves it and forwards it, as it does for `ProcessService`. Each request names
the environment and the Compose service.

| Call               | Content                                                                                                                             | Token |
| ------------------ | ----------------------------------------------------------------------------------------------------------------------------------- | ----- |
| `WriteServiceFile` | A file of a bind mount, with its mode. Accepted before `StartService` only.                                                         | no    |
| `StartService`     | Command, environment, working directory, user, health check, and the hash of the token. Accepted once.                              | no    |
| `GetServiceState`  | Starting, healthy, unhealthy or exited, with the exit code. The output only when the token is present.                              | no    |
| `ExecInService`    | Run a command, with a user and a time limit. It streams the output and the exit code.                                               | yes   |
| `ReadServiceFile`  | Stream a file.                                                                                                                      | yes   |
| `StopService`      | Stop the service command. For `main`, the guest in `main` stops the processes of the container (`HC-I`), and the call has no token. | yes   |

Each call needs an entry in `authzRules`, a method in the Go and the Python client, and an entry in
`proto/testdata/client-parity/rpc_coverage.json`. The checks of the repository fail without them.

#### The token

A token cannot come from the template: all actors of a service set share it, and Substrate has no
environment per actor. The provider thus makes a random token for each environment and keeps it in
memory. `ate-env-api` passes it on and stores nothing, thus each replica can serve each call.
`StartService` carries only the SHA-256 of the token. A service guest keeps the hash and refuses a
call that needs the token and does not have it.

The token is the only control on these calls. The listener of the guest in `main` has no
authentication, and a process in the environment can reach it and the ports of the service guests.
No guest can tell a call of `ate-env-api` from a local call. The calls without a token are safe for
these reasons only:

- `WriteServiceFile` and `StartService` close when the service starts, and the provider starts each
  sidecar before the agent runs.
- `GetServiceState` without the token returns only what a port check also shows.
- `StopService` for `main` stops only processes that the agent can stop too. A token on this call
  would pass through `main` while the processes of the agent still run.

The forward has one known weak point: the environment and the files of a sidecar, and later the
token, pass through the memory of the guest in `main`. A root process in `main` can read them there.
The rules are:

- The guest in `main` sets `PR_SET_DUMPABLE` to 0 before the first forward. On Linux a read of its
  memory then needs `SYS_PTRACE`, which Substrate does not grant. The spike checks this on both
  classes (question 1). A class that fails the check does not keep the containers apart (`HC-B`).

- The provider sends no call with the token before the agent is finished, except after a failed
  start.
- With a separate verifier, Harbor stops `main` before the last collection from the sidecars. The
  token passes after that.
- In the other modes (a shared verifier, or a step that is not the last) Harbor collects from a
  sidecar while `main` runs. The token then depends on the first rule only. If a root process that
  the agent left gets the token, it can run a command in a sidecar.

A direct ingress port for each service guest removes the weak point, because no call then passes
through `main`. The spike tests this (open question 9).

Port 80 belongs to the guest in `main`. A task whose service declares port 80 is refused until the
guest port can change (open question 1).

### Start order and health (HC-F)

Substrate starts all containers of an actor together. The order of Compose comes from the service
guests: a service guest starts its command when a `StartService` call arrives.

`start()` of the provider does this after the create:

1. It copies the files of the bind mounts into each sidecar (`WriteServiceFile`).
2. It sorts the services by `depends_on`, and starts each service whose dependencies meet their
   condition (`StartService`).
3. It reads the state until each service is healthy, or started when it has no health check. A
   service with `service_completed_successfully` must exit with code 0.
4. It fails the start when a service exits, or when its health check fails after `start_period` and
   `retries`. The error names the service and holds the end of its output.

`create_timeout_sec` covers the create and these steps (`HB-2`). A failed start deletes the
environment.

The golden snapshot holds the containers before a service command runs. Each rollout thus pays the
start time of its services. A snapshot with healthy services is a later step (open question 3).

### Templates and the API (HC-G)

`CreateEnvironmentRequest` gets a repeated `services` field. Each entry has the Compose name, the
aliases, an image by digest, limits, capabilities and volume mounts. `rootfs_image` stays the image
of `main`. The request also has a `main_user` field, for a `main` with a non-root `USER` (`HC-D`). A
request without `services` behaves as today.

The command, the environment, the working directory, the user and the health check of a service are
not in the entry. They go to the service guest with `StartService` (`HC-E`), for three reasons:

- Substrate `v1.1.0` has no environment per actor. `env` is a field of the template's containers
  only, with at most 32 variables.
- A value in a template is stored there for each reader of the template, and it can be a secret.
- Tasks that differ in these values only share one template and one golden snapshot.

The rules of the derived template and of the request are:

- `ate-env-api` derives one template for the set. The name is `<base>-<12 hex>`, the shape and the
  length of the derived names of today, thus the limit of 63 characters does not change. The 12
  digits are the start of a SHA-256 over the image of `main`, `main_user` and the ordered service
  entries. Two tasks with the same set share a template and a golden snapshot.
- A Compose service name is not always a valid container name. Substrate accepts a DNS-1123 label of
  at most 63 characters, and `my_db`, `Redis` and `web.app` are valid in Compose. The container of a
  service is thus `svc-<n>`, with `n` from the order of the entries. The Compose name stays in the
  hosts file, the service calls, the record and each error.
- The container of `main` is the first container of the base template (`guest` in the manifest of
  `ate-env`). A base template can have more containers, and the derived template keeps them. The
  server refuses a set when a `svc-<n>` name is in the base template, or when the base containers
  and the services are more than 10 together.
- These templates must count as derived templates for the quota and the sweep of
  [template-gc.md](../ate-env-api/template-gc.md). The rule of `TG-A` does not match them today:
  `DerivedTemplateBase` (`internal/ate/imagetemplate.go`) compares the suffix with the digest of the
  first container's image. Pull request 3 extends that one function. When a template has service
  containers, it computes the hash from the containers of the template and compares it. A service
  container is one whose command starts the guest in service mode, thus the extra containers of a
  base template do not count. The quota, the sweep and `internal/reporter` call this function.
  `derivedTemplateMatchesName` (`internal/apiservice/templaterecover.go`) has its own copy of the
  comparison and changes with it. Pull request 3 also updates the text of `TG-A`.
- `GetServerInfo` lists the feature `compose_services`. The provider refuses a Compose task on a
  server without it.
- The egress policy is one policy for the actor. For `internal: true` on all networks the create
  sends an `EgressPolicy` with no rules, as `HB-32` does for `no-network`. An absent policy is not
  the same: the server then writes its default policy (`--default-egress-policy-file`, `HB-37`),
  which can allow egress. In all other cases the policy of the trial applies (`HB-32` to `HB-39`). A
  task that gives the network to a sidecar and not to `main` is refused: `main` can reach what the
  sidecar can.
- `EnsureImageTemplate`, `GetImageStatus` and `WarmImage` accept the same service set, thus the warm
  step of `HB-23` covers Compose tasks. `GetImageStatus` is necessary because `PreflightWarmer`
  polls it for the golden snapshot. The methods of both clients and the pairs of `PreflightWarmer`
  get the service set too.

### Builds without a Docker daemon (HC-H)

A service with `build` is built once in the prepare step and used by digest, as issue #46 decides.
The provider reuses the build modes of `images.py` for each build context.

- `build=cloud-build` is the daemonless mode. The digest comes from the build result. A tag is
  resolved through the registry API in Python. The `docker` binary is not needed in this mode.
- `build=local` stays for a machine with Docker.
- `build=none` refuses a service with `build` and no image.

The provider reads the configuration of each service image from the registry, because the template
sets the command of each container. Each field is inherited on its own, as in Compose:

| Field        | Result                                                                             |
| ------------ | ---------------------------------------------------------------------------------- |
| `ENTRYPOINT` | From the image, unless `entrypoint` is set.                                        |
| `CMD`        | From the image, unless `command` or `entrypoint` is set.                           |
| `ENV`        | From the image. `environment` and `env_file` add or replace each variable by name. |
| `WORKDIR`    | From the image, unless `working_dir` is set.                                       |
| `USER`       | From the image, unless `user` is set.                                              |

### What the provider declares (HC-I)

`capabilities` reports `docker_compose` as true when the task directory has a `docker-compose.yaml`.
Harbor reads `capabilities` in the base constructor and in the trial before `start`, thus the value
must come from local state and not from the server. `start` then refuses the task, before a build
and before the create, when the server does not list `compose_services`. `exec`, upload, download
and the verifier use `main`.

Harbor requires more from a provider that reports `docker_compose` (`EnvironmentCapabilities` in
Harbor `0.25.0`). The trial runs collect hooks in a sidecar and downloads artifacts from a sidecar.
With a separate verifier it stops `main` before the last collection. The provider thus implements
these calls:

- `service_exec`, `service_download_file`, `service_download_dir` and `service_is_dir` for a
  sidecar, through the service guest.
- `stop_service("main")`: the guest in `main` stops each process of the container. The guest stays,
  because it is the ingress of the actor. In an image with a non-root `USER` the guest cannot signal
  a root process that `sudo` started. The call then fails and names the process, and Harbor logs it.
- `stop_service` for a sidecar: the service guest stops the service command.

`ate_env.json` lists the services with their state at the end of the start.

## Failure modes

| Case                                                    | Result                                                                                             |
| ------------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| A service exits during the start                        | The start fails. The error names the service and its exit code, and holds the end of its output.   |
| A health check does not pass                            | The same, after `start_period` and `retries`.                                                      |
| A sidecar exits during the trial                        | The state shows it. The provider logs it at `stop`. The trial is not interrupted.                  |
| Two services bind one port                              | The second service fails to start. The error names the port and both services.                     |
| A resume after a suspend                                | Each service process continues. The provider reads the state once and logs a service that is down. |
| The server has no `compose_services` feature            | `start` refuses the task before a build and before the create.                                     |
| The class template is gVisor and `HC-B` needs a microVM | The task is refused before start. The reason names the template.                                   |

## Compatibility and upgrade

- A task without a Compose file takes the path of today. A request without `services` is unchanged.
- An old server with a new provider refuses Compose tasks as today. A new server with an old
  provider sees no change.
- Pull request 5 changes `HB-20`, the Compose row of [the Harbor plan](../harbor/README.md), and the
  limits list of `integrations/harbor/README.md`.
- The NeMo Gym rows `NG-20` and the Compose capabilities stay "not planned".

## Security

This plan changes the core API and the guest. Pull requests 3 and 4 update
`docs/security/threat-model.md`.

- New wire fields and calls: `services` and the user of `main` on create, and
  `ServiceContainerService`. A caller can now choose the command, the environment and the
  capabilities of more containers. The same admission rules apply to each container.
- Capabilities and users: the guest of a sidecar runs as root with five more capabilities, and a
  `main` with a non-root `USER` gets `SETUID` and `SETGID` (`HC-D`).
- Trust between containers: a sidecar can hold an answer or a key. The spike measures what `main`
  can read. `HC-B` restricts the sandbox class when it must.
- The service guests add listeners on `127.0.0.1`. A call that runs a command, reads a file or stops
  a service needs the token, which is the only control. The token is thus a secret of the same
  weight as the sidecar's own data. `HC-E` names the calls without a token and the weak point of the
  forward through `main`.
- The agent can reach each service port, as it can under Compose on one network. It can also bind a
  free port that a service expects. The start order binds the service ports before the agent runs.
- Egress is one policy for the actor. A sidecar gets no wider egress than `main`.

## Testing

- Unit tests of the parser and the classifier with fixture Compose files, one per row of the table.
- Unit tests of the provider against the fake `ate-env-api` in `tests/fakes.py`, with a fake service
  state.
- Go tests of the derived template, the hash, and the service guest (order, health check, token,
  user).
- The parity tests of the Go and the Python client for each new call.
- A Kind end-to-end test with a two-service task: `main` reads a value from a sidecar by its service
  name, then a suspend and a resume.
- A GKE check on a microVM pool and on a gVisor pool that repeats question 1 of the spike.
- The classifier run on the datasets of issue #46. The pull request records the totals.

## Pull requests

| #   | Content                                                                                                                                                                                                                                            | Criteria                             |
| --- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------ |
| 0   | The spike report on issue #46. No code.                                                                                                                                                                                                            | decides `HC-B`                       |
| 1   | This plan and the criteria.                                                                                                                                                                                                                        | all added                            |
| 2   | Provider: the Compose parser, the classifier and the `check` command. A Compose task is still refused.                                                                                                                                             | `HC-1` to `HC-9`, `HC-39`, `HC-40`   |
| 3   | Proto and `ate-env-api`: `services`, the derived template and its rule, the feature name. `ServiceContainerService` in the proto, the server, `authzRules`, and the Go and Python clients. The service set in `PreflightWarmer`. The threat model. | `HC-10` to `HC-16`, `HC-41`          |
| 4   | Guest: service mode, the service calls, the stop of `main`, the hosts file, the user, the token.                                                                                                                                                   | `HC-17` to `HC-23`, `HC-42`, `HC-43` |
| 5   | Provider: start, order, state, the service calls, capabilities. Changes `HB-20`.                                                                                                                                                                   | `HC-24` to `HC-33`                   |
| 6   | Builds: a build per service, tag resolution without `docker`.                                                                                                                                                                                      | `HC-34` to `HC-36`                   |
| 7   | The Kind end-to-end test, the GKE check, the README and an example.                                                                                                                                                                                | `HC-37`, `HC-38`                     |

## Open questions

1. Can the actor's ingress use a port other than 80, so that a service can own port 80? Proposal:
   ask in the spike. Until then, refuse the task.
2. Should a sidecar restart when it exits (`restart: always`)? Proposal: no in the first version.
   The state reports the exit.
3. Should the provider take a snapshot after the services are healthy and fork each rollout from it?
   Proposal: a later plan. It needs fork support in the Harbor provider.
4. Which variables does Harbor set for interpolation in a Compose file? Proposal: support `${VAR}`
   and `${VAR:-default}` with the variables that Harbor's Docker environment sets, and refuse an
   unset variable without a default.
5. Is 10 containers enough? The largest file in the count has 5 services.
6. `shm_size` above 64 MiB: can a memory volume at `/dev/shm` replace it? Proposal: test in the
   spike. Until then, refuse.
7. Should `ate-env` (the CLI) create a Compose environment? Proposal: no. The provider is the only
   caller in this plan.
8. Can the provider merge the files of `--extra-docker-compose`? Proposal: a later pull request. The
   merge must follow the rules of Compose for each key. Until then, refuse.
9. Can a call reach a service guest without a pass through `main` (`HC-E`)? Proposal: test a direct
   ingress port in the spike. If there is none, choose between two answers for the modes in which
   `main` runs during the collection: accept the gap and document it, or refuse a sidecar collection
   in these modes.
