# Docker Compose tasks without a Docker daemon: acceptance criteria

Status: proposal, 2026-12-30, written against `env-rl` `main` at `2909c2f9`, Substrate `v1.1.0` and
Harbor `0.25.0` (the version in `uv.lock`). No row is met. The plan is [README.md](./README.md). The
spike of decision `HC-B` comes before each code pull request. Its result can change the rows of
group I.

Status values: **met** (on `main`, with the tests named), **PR** (an open pull request meets it),
**open** (planned, no pull request), **not planned** (decided against; see [README.md](./README.md),
Non-goals).

Ids run `HC-1` to `HC-38` in document order. `HC-39` to `HC-43` came with the review, and each sits
with its group. The letter in a section title names the group and is not part of the id. A sidecar
is a Compose service other than `main`. The Tests column names the planned tests. A pull request can
change a test name when it sets the row to met.

## Parser and classifier (P)

Pull request 2. Python, in `integrations/harbor`. No cluster.

| ID    | Criterion                                                                                                                                                                                                                                                 | Status | Tests                                                       |
| ----- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------ | ----------------------------------------------------------- |
| HC-1  | The parser reads `environment/docker-compose.yaml` in Python and returns the services, networks and volumes. It does not run the `docker` binary.                                                                                                         | open   | `test_hc1_parser_reads_the_fixture_without_docker`          |
| HC-2  | The classifier places a task in one of two groups: runs, or refused. A refused task has one reason per key, and each reason names the service and the key.                                                                                                | open   | `test_hc2_each_refused_key_has_a_reason`                    |
| HC-3  | The classifier refuses each key that the table of `HC-C` does not name. An unknown key is not ignored.                                                                                                                                                    | open   | `test_hc3_unknown_key_is_refused`                           |
| HC-4  | The classifier refuses `privileged`, a Docker socket mount, `devices`, `network_mode: host` and `none`, `ipam`, a fixed address, `pid`, `ipc`, `ulimits`, a GPU and `deploy.replicas` above 1, `secrets` and `configs`.                                   | open   | `test_hc4_refused_keys` (one case per key)                  |
| HC-5  | The classifier refuses networks that separate services. It accepts one network, and more networks that each hold all services.                                                                                                                            | open   | `test_hc5_separate_networks_are_refused`                    |
| HC-6  | The classifier refuses a port that two services declare, a service that declares port 80 or a port of the service guests, more than 10 services with `main`, and `shm_size` above 64 MiB.                                                                 | open   | `test_hc6_port_and_size_limits`                             |
| HC-7  | The classifier refuses a bind mount from outside the task directory and an `env_file` outside it. A path with `..` that leaves the task directory is refused.                                                                                             | open   | `test_hc7_paths_stay_in_the_task_directory`                 |
| HC-8  | Interpolation supports `${VAR}` and `${VAR:-default}`. An unset variable without a default refuses the task.                                                                                                                                              | open   | `test_hc8_interpolation`                                    |
| HC-9  | `python -m ate_env_harbor.compose check <path>` prints one line per task with the group and the reasons, and the totals. It needs no cluster and no `docker`. The exit code is 0 when each task runs.                                                     | open   | `test_hc9_check_command_output`, `test_hc9_check_exit_code` |
| HC-39 | A task is refused before start when Harbor passes extra Compose files (`extra_docker_compose_paths` is not empty). The reason names the files.                                                                                                            | open   | `test_hc39_extra_compose_files_are_refused`                 |
| HC-40 | The keys of `main` follow their table in `HC-C`. A keep-alive command and a `healthcheck` are ignored with a log line. Another `command` or `entrypoint`, and a sidecar that waits for `main` with a condition other than `service_started`, are refused. | open   | `test_hc40_main_keys` (one case per row)                    |

## API and templates (A)

Pull request 3. Go, in `proto` and `internal/apiservice`.

| ID    | Criterion                                                                                                                                                                 | Status | Tests                                                           |
| ----- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------ | --------------------------------------------------------------- |
| HC-10 | `CreateEnvironmentRequest` has a repeated `services` field. A request without it behaves as on `b264b668`.                                                                | open   | `TestHC10_CreateWithoutServicesIsUnchanged`                     |
| HC-11 | `ate-env-api` derives one template with one container per service after the `main` container. Each container has the guest volume, and the guest is its command.          | open   | `TestHC11_DerivedTemplateHasOneContainerPerService`             |
| HC-12 | The template name ends in a hash of the base template and the ordered service entries. The same set gives the same name. A change of one field gives another name.        | open   | `TestHC12_TemplateHashIsStable`, `TestHC12_TemplateHashChanges` |
| HC-13 | The server refuses a service image without a digest, a duplicate or empty service name, the name `main`, more than 9 services, and a capability outside the allowed list. | open   | `TestHC13_ServiceValidation` (one case per rule)                |
| HC-14 | A Compose template counts as a derived template for the quota and the sweep of `TG-A`.                                                                                    | open   | `TestHC14_ComposeTemplateIsSwept`                               |
| HC-15 | `GetServerInfo` lists the feature `compose_services`. `EnsureImageTemplate` and `WarmImage` accept the same service set and return the same template name as the create.  | open   | `TestHC15_ServerInfoFeature`, `TestHC15_EnsureAndCreateAgree`   |
| HC-16 | `docs/security/threat-model.md` describes the `services` field, the trust between the containers of one actor, and the result of the spike.                               | open   | review                                                          |

## Guest service mode (G)

Pull request 4. Go, in `guest`.

| ID    | Criterion                                                                                                                                                                             | Status | Tests                                                           |
| ----- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------ | --------------------------------------------------------------- |
| HC-17 | A guest in service mode starts the service command when a `StartService` call arrives, and not before. It uses the command, environment, working directory and user of the entry.     | open   | `TestHC17_ServiceStartsOnCall`                                  |
| HC-18 | A guest in service mode serves the state, the start, the stop, a command run and a file or directory read. The PTY, upload and port calls of the `main` guest answer `UNIMPLEMENTED`. | open   | `TestHC18_ServiceModeCalls`                                     |
| HC-19 | The service guest runs the health check with `interval`, `timeout`, `retries` and `start_period`, and reports starting, healthy, unhealthy or exited with the exit code.              | open   | `TestHC19_HealthCheckStates`                                    |
| HC-20 | The service guest keeps the end of the service output under the log limit of the guest and returns it with the state.                                                                 | open   | `TestHC20_ServiceOutputIsCapped`                                |
| HC-21 | A service guest refuses a call without the actor token. The token is in the environment of the service containers only. It is not in the `main` container, a log or a record.         | open   | `TestHC21_CallWithoutTokenIsRefused`, `TestHC21_TokenNotInMain` |
| HC-22 | The `main` guest forwards a service call from `ate-env-api` to the port of the service guest. It does not offer this path to a process in the environment.                            | open   | `TestHC22_MainGuestForwardsServiceCalls`                        |
| HC-23 | Each container has an `/etc/hosts` file that maps each service name, `hostname` and alias to `127.0.0.1`.                                                                             | open   | `TestHC23_HostsFileHasEachName`                                 |

## Provider start and state (R)

Pull request 5. Python, in `integrations/harbor`. It changes `HB-20`.

| ID    | Criterion                                                                                                                                                                                       | Status | Tests                                                                                |
| ----- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------ | ------------------------------------------------------------------------------------ |
| HC-24 | `start` creates one environment for a Compose task with the service set. The Harbor service `main` is the container of `exec`, upload, download and the verifier.                               | open   | `test_hc24_start_creates_one_environment_with_services`                              |
| HC-25 | `start` starts the services in `depends_on` order and waits for `service_started`, `service_healthy` or `service_completed_successfully`. A cycle refuses the task before start.                | open   | `test_hc25_start_order`, `test_hc25_cycle_is_refused`                                |
| HC-26 | A service that exits or stays unhealthy fails the start. The error names the service and the exit code and holds the end of its output. The environment is deleted (`HB-2`).                    | open   | `test_hc26_failed_service_fails_the_start_and_deletes`                               |
| HC-27 | `create_timeout_sec` covers the create and the service start.                                                                                                                                   | open   | `test_hc27_timeout_covers_the_service_start`                                         |
| HC-28 | `capabilities()` reports `docker_compose` when the server lists `compose_services`. On another server the provider refuses a Compose task before start with a reason that names the feature.    | open   | `test_hc28_capability_follows_the_server_feature`                                    |
| HC-29 | A bind mount of a path in the task directory is copied into its container before the service starts. A named volume is one `durableDir` volume in each service that names it.                   | open   | `test_hc29_bind_mount_is_copied`, `test_hc29_named_volume_is_shared`                 |
| HC-30 | `ate_env.json` lists each service with its image digest and its state at the end of the start. `stop` logs a service that exited during the trial. No environment value of a service is logged. | open   | `test_hc30_record_lists_the_services`, `test_hc30_no_service_environment_in_the_log` |
| HC-31 | A task that gives the network to a sidecar and not to `main` is refused. `internal: true` on all networks gives an environment without an egress policy.                                        | open   | `test_hc31_egress_is_one_policy`                                                     |
| HC-32 | `service_exec`, `service_download_file`, `service_download_dir` and `service_is_dir` work on a sidecar. A collect hook of Harbor's trial runs in a sidecar and its artifact is downloaded.      | open   | `test_hc32_service_calls_on_a_sidecar`, `test_hc32_collect_hook_runs_in_a_sidecar`   |
| HC-33 | `stop_service("main")` stops each process of `main` and keeps the environment. A call to a sidecar still works after it. `stop_service` on a sidecar stops its command.                         | open   | `test_hc33_stop_main_keeps_the_sidecars`, `test_hc33_stop_a_sidecar`                 |

## Builds (B)

Pull request 6. Python, in `integrations/harbor`.

| ID    | Criterion                                                                                                                                                            | Status | Tests                                                     |
| ----- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------ | --------------------------------------------------------- |
| HC-34 | A service with `build` is built once per context digest and used by digest. `build=none` refuses a service with `build` and no image.                                | open   | `test_hc34_one_build_per_context`, `test_hc34_build_none` |
| HC-35 | With `build=cloud-build` the provider resolves a tag and reads the image configuration through the registry API. The `docker` binary is not on the path in the test. | open   | `test_hc35_cloud_build_needs_no_docker`                   |
| HC-36 | A service without `command` or `entrypoint` gets the `ENTRYPOINT`, `CMD`, `ENV`, `WORKDIR` and `USER` of its image.                                                  | open   | `test_hc36_image_configuration_fills_the_service`         |

## Isolation and end to end (I)

Pull request 7. The spike decides the class rule of `HC-37`.

| ID    | Criterion                                                                                                                                                                                                                      | Status | Tests                                                                   |
| ----- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------ | ----------------------------------------------------------------------- |
| HC-37 | On each sandbox class that the provider accepts for a Compose task, a root process in `main` cannot read the environment or the files of a sidecar. The provider refuses a Compose task on a class that fails this check.      | open   | GKE check `hc37_sidecar_secret_is_not_readable`, `test_hc37_class_rule` |
| HC-38 | A two-service task passes on Kind: `main` reads a value from the sidecar by its service name, the environment is suspended and resumed, and the read passes again. The README has a Compose section and the classifier totals. | open   | `test_hc38_compose_task_e2e` (Kind)                                     |
