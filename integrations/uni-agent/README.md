# uni-agent on Agent Substrate

A [uni-agent](https://github.com/verl-project/uni-agent) sandbox provider that runs
each episode in an Agent Substrate environment through `ate-env-api`, an `r2e_gym`
task that grades the episode with hidden tests in the same environment, and the
tooling that turns SWE datasets into uni-agent task rows with digest-pinned images.
Used by `examples/Qwen3.5-35B-A3B-verl`.

## Install

```bash
pip install ./clients/python             # ate_env_rl client
# uni-agent is not on PyPI: install the pinned commit without its dependency list (it declares none that
# matter here beyond the five below), then this package
git clone --filter=blob:none https://github.com/verl-project/uni-agent.git && git -C uni-agent checkout 174b040
pip install --no-deps ./uni-agent && pip install pydantic pyyaml httpx jsonschema openai
pip install ./integrations/uni-agent     # this package
# make every Python process register the provider and task with uni-agent:
echo "import uni_agent_substrate._register" > "$(python3 -c 'import site;print(site.getsitepackages()[0])')/uni_agent_substrate.pth"
```

Check: `python3 -c "from uni_agent.sandbox import get_sandbox_cls; print(get_sandbox_cls('ate_env'))"`.

## Provider `ate_env`

Task config entry:

```yaml
- name: r2e_gym
  sandbox:
    provider: ate_env
    runtime_timeout: 3600
    sandbox_kwargs:
      endpoint: https://ate-env-api.ate-env.svc:7777   # default (TLS); trust bundle below
      atespace: ate-env
      template: swe-2c6g              # base ActorTemplate; derived per rootfs image
      image_digests: /workspace/agent/images.json   # tag -> digest-pinned ref
```

`ate-env manifest` deploys `ate-env-api` with TLS by default, for the name
`ate-env-api.<namespace>.svc` only. The provider defaults `endpoint` to
`https://ate-env-api.ate-env.svc:7777` (TLS); set `SUBSTRATE_ENV_TLS_CA_FILE` on the Ray
workers to the servicedns trust bundle (the top-level README's `ca.pem`). Callers still
running `ate-env manifest --api-tls=off` must pass an explicit plaintext `endpoint` without
`https://` (for example `ate-env-api.ate-env.svc:7777`) and leave `SUBSTRATE_ENV_TLS_*`
unset.

The row's `sandbox.image` must be digest-pinned or present in `image_digests`
(Substrate rejects tags). Commands run through `Env.start_process` with output
collected in `stream_window_s` windows (default 240 s) so long test runs survive the
router's stream timeout; `open_shell` keeps `cd` and exports across commands without
tmux. Environments have no egress. Inside Ray, one detached actor per job,
`<actor_prefix>-sandbox-coordinator`, gates environment start-ups job-wide at
`SANDBOX_STARTUP_CONCURRENCY` (also `startup_concurrency` in `sandbox_kwargs`; uni-agent's own
semaphore is per process) and tracks every environment id with a lease the owner renews: ids whose
owner never got ready, died, or could not delete them are deleted by its sweep, so no orphan keeps a
booking. `start_wait_s` bounds how long a session waits for the pool (full pool: recreate; slow wake:
same environment); `stop_retry_s` (120) retries deletes while the actor is mid-operation.

### Caller authentication

By default, `auth_token_env` is `"SUBSTRATE_ENV_AUTH_TOKEN"`. With that default, `AteEnvSandbox`
calls `ate_env_rl.resolve_auth_token_source()` at construction, so workers can authenticate with
either `SUBSTRATE_ENV_AUTH_TOKEN` or `SUBSTRATE_ENV_AUTH_TOKEN_FILE` (reloaded on atomic file
replacement by the cached `Client` and coordinator `Client`). Construction raises `ValueError` if
both `SUBSTRATE_ENV_AUTH_TOKEN` and `SUBSTRATE_ENV_AUTH_TOKEN_FILE` are set, or if
`SUBSTRATE_ENV_AUTH_TOKEN` contains control or non-ASCII characters. It also raises `ValueError`
when `SUBSTRATE_ENV_AUTH_TOKEN_FILE` points to a missing, unreadable, empty, non-UTF-8,
control-character, or non-ASCII file.

When `auth_token_env` names any other environment variable, `AteEnvSandbox` reads only that variable
(trimmed, with empty or whitespace-only treated as no token) and ignores both
`SUBSTRATE_ENV_AUTH_TOKEN` and `SUBSTRATE_ENV_AUTH_TOKEN_FILE`.

Known limit: `<actor_prefix>-sandbox-coordinator` is a detached Ray actor created with
`get_if_exists=True`. It receives the token-file path as a plain string and reads that path inside
its own process, so the path must exist on the node where the coordinator actor runs (for example,
a projected Secret volume mounted at the same path across Ray workers). Because
`get_if_exists=True` reuses an already running coordinator, the actor keeps the token source from
when it was first created until it is restarted.

### Lost-sandbox errors

Data-plane and startup failures from a crashed, deleted, unreachable, replaced, or restarted
environment raise subclasses of `ate_env_rl.errors.InfrastructureError`. Public
`AteEnvSandbox.exec` and `AteEnvShell.run` raise the mapped error even while actor status still
reads `RUNNING`:

- `SandboxLostError` (subclass of `SandboxUnavailableError`, `retryable=True`) on post-start
  `exec`, `AteEnvShell.run`, `read_file`, `write_file`, `upload_file`, and `download_file` calls
  when the sandbox is confirmed lost. Its `reason` is `"crashed"` (with `crash_reason` from the
  control plane, empty when unavailable), `"deleted"` (`DELETING` or `NotFound`), `"unreachable"`
  (a `RUNNING` actor whose guest does not answer), `"replaced"` (a different actor `uid`), or
  `"restarted"` (a different guest boot ID, such as a cold boot during a command whose output
  stream answers `NotFound` for the process). After `start`, `ate-env-start-failure: crashed`
  raises `SandboxLostError(reason="crashed")` with zero retries and one liveness probe to fill
  `crash_reason`.
- `SandboxStartError` during `start`: `ate-env-start-failure: crashed` raises
  `SandboxStartError(reason="crashed", retryable=True)` with zero retries, and control-plane errors
  during `create` (missing template, `InvalidArgumentError`, `PermissionDeniedError`,
  `FailedPreconditionError`, or non-retryable gRPC statuses) raise
  `SandboxStartError(retryable=False)`. After `start`, a `SandboxStartError` with another reason
  (such as `"no-capacity"`) is raised unchanged.
- `SandboxUnavailableError` (`retryable=True`) on environment or actor `NotFoundError`,
  transport errors (`UNAVAILABLE`, `DEADLINE_EXCEEDED`, `INTERNAL`, `ABORTED`, `NOT_FOUND`),
  or startup `TimeoutError` during `create` or the readiness probe. After `start`, when a single
  liveness probe confirms the sandbox is lost, the call raises `SandboxLostError` from the first
  error. When the probe shows the sandbox alive, fails, or the server answers `Unimplemented`,
  `SandboxUnavailableError` is raised unchanged.
- `SandboxProtocolError` (`retryable=False`) on `InvalidArgumentError`, `PermissionDeniedError`,
  non-exit `FailedPreconditionError` (except guest filesystem rejections on file calls), or other
  gRPC errors.
- `CommandStartError` (`retryable=False`) on non-environment `NotFoundError` from a command or
  file call (for example, `process "<id>" not found`). When the output stream of a started process
  answers `NotFound` and a single probe confirms the sandbox is lost (such as a cold-boot restart),
  the call raises `SandboxLostError` from `CommandStartError`.

In-guest non-zero exits return `ExecResult` with that exit code. Command timeouts return
`ExecResult(exit_code=-1)`, so `SandboxShell.run` sees `exit_code=-1` with `timed_out=False`.
Guest process-start `INTERNAL` failures (`starting process: ...`, such as a missing working
directory or executable) and guest concurrent-process cap rejections (`RESOURCE_EXHAUSTED` matching
`maximum concurrent processes limit reached (...); ...`) return `ExecResult(exit_code=127)` on
public `exec` and `AteEnvShell.run` when the sandbox is alive and raise when it is dead. Guest
missing-file `NotFoundError` messages matching `file "<path>" not found`, guest filesystem
`INTERNAL` errors from `ReadFile` and `WriteFile` (such as reading a directory or a read-only
filesystem), path `PermissionDeniedError` rejections, path `InvalidArgumentError` rejections, and
special-file `FailedPreconditionError` rejections (`target path is not a regular file or directory`)
stay raw non-infrastructure exceptions. `ProcessExitedError` stays excluded from lost-sandbox
mapping.

### Liveness checks

`AteEnvSandbox.is_alive()` calls `Env.is_alive(timeout=10.0)` to check actor status, guest
reachability, and sandbox identity (`uid` and guest boot ID) without resuming a suspended sandbox.
It returns `False` for a dead guest behind a `RUNNING` actor, a `CRASHED`, `DELETING`, or missing
environment, a replaced or restarted sandbox, before `start()`, after `stop()`, or when the probe
fails. It returns `True` for a suspended or paused sandbox without waking it. Against a server that
answers `Unimplemented`, it falls back to reading environment status with the same 10 s deadline.

`start()` probes once with a 10 s deadline after its readiness probe succeeds and it exits
`self._startup_slot()`, so the `Env` records the sandbox `uid` and guest boot ID without holding a
startup slot. Because the identity probe runs outside `start_wait_s`, `start()` can take up to
`start_wait_s` plus 10 s, so `SANDBOX_STARTUP_TIMEOUT` must cover both. If that probe fails,
`start()` still succeeds and the first later probe of the `Env` records the identity.

A replaced or restarted sandbox whose data-plane calls succeed raises no error on those calls. Only
`is_alive()` detects it.

## Task `r2e_gym`

Metadata needs `expected_output_json`, `parsed_commit_content` (oracle only) and the
image on `sandbox.image`. Config: `eval_timeout` (900), `setup_timeout` (300),
`run_oracle_solution` (apply the gold patch instead of running the agent; must score 1.0).

## Datasets and images

```bash
pip install -e './integrations/uni-agent[datasets]'
python3 -m uni_agent_substrate.datasets --source r2e_gym_easy --max-instances 64 --images-out images.txt --out train.parquet
integrations/uni-agent/scripts/resolve_images.sh images.txt <region>-docker.pkg.dev/<project>/<dockerhub-remote-repo> images.json
python3 -m uni_agent_substrate.datasets --source r2e_gym_easy --max-instances 64 --image-digests images.json --out train.parquet
```

`datasets` (`--source r2e_gym_easy | r2e_gym | swe_rebench | swe_bench`, `--dataset`
to override the Hugging Face id, e.g. `R2E-Gym/R2E-Gym-V1`, `--split`, `--max-instances`,
`--shuffle-seed` for datasets sorted by repository, `--exclude-file`) emits
one row shape for every source: `prompt`, `task_name`, `sandbox.image` and the
instance metadata the task needs. Substrate only accepts digest-pinned images, so
`resolve_images.sh` resolves the tag references (`--images-out`) through an Artifact
Registry remote repository proxying Docker Hub (`crane digest`, nothing copied) or a
mirror (`MODE=mirror`), and `--image-digests` rewrites the rows to those references.
`MODE=hubapi` resolves through Docker Hub's tags API (no pulls, so thousands of tags
stay under the rate limit), `MODE=arapi` through an Artifact Registry listing, and
`MIRROR_NAME_SEP` addresses mirrors that flatten namespace and repository into one name.
In `MODE=mirror`, set `MIRROR_SOURCE_PREFIX` (for example `mirror.gcr.io`) to pull Docker Hub
images from an upstream mirror while keeping the original reference as the key in `images.json`.
Mirror mode skips tags whose digest already matches in `REGISTRY_REPO`, and both `mirror` and
`proxy` modes mint one `gcloud` OAuth token into a private temporary `DOCKER_CONFIG` (refreshed
every `CRANE_TOKEN_TTL` seconds and on HTTP 401), retry transient `crane` errors with exponential
backoff (`CRANE_MAX_ATTEMPTS`, `CRANE_RETRY_BASE_SEC`), and checkpoint `images.json` atomically
every `CHECKPOINT_INTERVAL` resolved images (default 10).

## Tests

```bash
pip install -e './integrations/uni-agent[test]' && pytest integrations/uni-agent/tests
```

Tests use the fake environment/guest services from `clients/python/tests/fakes.py`.
