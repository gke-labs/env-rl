# Acceptance criteria: OpenHands on sandboxenv-rl

Status: describes `main` at `40d7ef88` (2026-11-12). Met: OH-1 to OH-4 and OH-6 to OH-9. Out of
scope: OH-5 (D-5). Stretch, not started: OH-10, OH-11. Open, not run: OH-12, OH-13. Follow-up:
OH-14. OH-22 to OH-27 are met by #177. The live criteria were measured from 2026-10-26 to 2026-10-27
on the plan's branch heads, combined before they merged (the "combined states" below); merged `main`
has not been run live since (OH-12). [test-plan.md](./test-plan.md) says how to re-run each
criterion. Lost-sandbox criteria (`OH-15` to `OH-21`) are met by #198 (issue #139). Their unit tests
live in `integrations/openhands/tests/test_workspace.py`. Liveness criteria (`OH-28` to `OH-31`,
issue #140) describe `main` at `38c1114` and are open. They build on `AE-28`, `AE-29` and `FL-88`,
and `OH-30` refines `OH-17`. Base template setup criteria (`OH-32` to `OH-36`, issue #230) describe
`integrations/openhands/hack/setup.sh` against `main` at `de09244` and are met by #259.

Conventions:

- Test cluster: a GKE 1.37 test cluster, gVisor workers on e2-standard-16 nodes, 2 CPU / 4 GiB per
  environment, Substrate v0.6.0, later `475f49b0`. Five workers, one for each node; 35 environments
  run at once. Snapshots in a bucket in another region than the cluster.
- `$API` is ate-env-api, port-forwarded
  (`kubectl -n ate-env port-forward svc/ate-env-api 7777:7777`). `$TOKEN` is the caller token from
  the `ate-env-api-token` Secret; ate-env-api runs with `-auth-token-file`.
- `$BASE` is the base OpenHands template `oh-agent-server` (layer, sidecar, readiness URL, session
  key `$OHKEY`), registered as [`examples/openhands/demo.sh`](../../../examples/openhands/demo.sh)
  does. `<registry>` is the registry that holds the layer and the ate-env images.
- `$VENV` is a Python 3.12 venv with `clients/python[dev]`, `integrations/openhands[test]` and
  openhands-sdk 1.55.0.
- "No leak" means the actor count in the `ate-env` atespace returns to the count before the run
  (`kubectl ate get actor -a ate-env | wc -l`).
- Evidence: transcripts and timing files of the recorded runs are kept outside the repository; the
  numbers below are copied from them, with the commit under test.
- Combined states (`f06f1dc`, `bcabb35`, `00e697e`, `389f428`) are local merges of the open branch
  heads with `main`, built into the images under test. They were not pushed; the pull requests they
  combine are named with each result.
- Table columns: the top table (`OH-1` to `OH-14`) records live-cluster `Evidence`, while the
  `Lost sandbox` (`OH-15` to `OH-21`), `TLS to the port proxy` (`OH-22` to `OH-27`), `Liveness`
  (`OH-28` to `OH-31`), and `Base template setup` (`OH-32` to `OH-36`) tables list hermetic unit
  `Tests`.

| ID    | Criterion                                                                                                         | Status                   | Evidence                                                                                                                                                            |
| ----- | ----------------------------------------------------------------------------------------------------------------- | ------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| OH-1  | #14 up to `main`; all suites and CI green                                                                         | met                      | `5ffe3fe` (2026-10-26): OpenHands 68 passed, 1 skipped; Go and Python suites; CI green                                                                              |
| OH-2  | Upstream example 17 runs live with only the workspace line changed; pause and resume keep a file                  | met                      | `00e697e` (combined state 3): 22.0 s and 23.1 s runs; marker survives; no leak                                                                                      |
| OH-3  | An agent-sandbox-rl OpenHands rollout runs live with only its imports changed                                     | met                      | `00e697e`: smoke 8/8 in 13.6 s; conversation 8/8 in 35.4 s; diff is the 2 imports                                                                                   |
| OH-4  | An R2E-Gym episode runs live and gives the reference rewards                                                      | met                      | `00e697e`: django-11099 and sympy-20590, gold 1.0 and empty 0.0, 4/4                                                                                                |
| OH-5  | The layer is published multi-arch and signed, and the README pins its digest                                      | out of scope (D-5, #295) | No published OpenHands image; users build the layer                                                                                                                 |
| OH-6  | With the caller token required, commands, files and the event WebSocket work; the token never reaches the sandbox | met                      | `f06f1dc` (combined state): 20/20 checks                                                                                                                            |
| OH-7  | Warm, cold and contended acquire numbers recorded next to agent-sandbox's                                         | met (record only)        | `bcabb35` (combined state 2): table below; burst on new images 0/32 and 0/64 crashed after the fixes                                                                |
| OH-8  | Docs and threat model describe the merged behavior                                                                | met                      | Doc review round 2 (2026-10-27): no blocking or before-merge finding; the drift found on 2026-11-09 is fixed by #345 (`40d7ef88`), checked on `main` (section OH-8) |
| OH-9  | The plan pull requests are approved and merged                                                                    | met                      | All 15 squash-merged by 2026-11-02; CI green on `main`                                                                                                              |
| OH-10 | A Tunix DeepSWE episode runs with `sandbox_backend: substrate` on a fork branch                                   | stretch, not started     | —                                                                                                                                                                   |
| OH-11 | A draft upstream pull request adds `AteEnvWorkspace` to OpenHands                                                 | stretch, not started     | —                                                                                                                                                                   |
| OH-12 | Merged `main` passes the live regression on the test cluster                                                      | open, not run            | —                                                                                                                                                                   |
| OH-13 | OH-2, OH-3, OH-4 and OH-12 pass on Substrate `274605f1`                                                           | open, not run            | —                                                                                                                                                                   |
| OH-14 | Code in an environment cannot read the agent-server session key, also through `/proc`                             | follow-up                | #268 removed the key from commands; the `/proc` read remains                                                                                                        |

Lost-sandbox unit criteria (`OH-15` to `OH-21`) sit in the [Lost sandbox](#lost-sandbox) table
below. TLS unit criteria (`OH-22` to `OH-27`) sit in the
[TLS to the port proxy](#tls-to-the-port-proxy) table below. Liveness unit criteria (`OH-28` to
`OH-31`) sit in the [Liveness](#liveness) table below. Base template setup unit criteria (`OH-32` to
`OH-36`) sit in the [Base template setup](#base-template-setup) table below.

## Notes added 2026-11-09

- The Python client is `ate-env-rl` (module `ate_env_rl`) since #232. Where a criterion or an older
  transcript says `ate_env`, read `ate_env_rl`. OH-3's rule is unchanged: the upstream file changes
  only its two imports, to `ate_env_openhands.agent_sandbox_rl`.
- OH-5 is out of scope (D-5): the project publishes no OpenHands image. #295 removed the layer from
  the release pipeline.
- The repository owns property-level criteria that overlap this plan's findings:
  [ate-env-api](../ate-env-api/acceptance-criteria.md) (AE-1 to AE-5, derived templates; WF-1 to
  WF-8, wake, fail-fast and cancellation for guest calls) and
  [port proxy](../port-proxy/acceptance-criteria.md) (PP-1 and PP-2, the path and the query
  forwarded as sent). This plan checks only what an OpenHands user sees (OH-12, OH-13) and cites
  those.

## OH-1: #14 up to `main`

- Setup: a checkout of the branch under test; `$VENV`.
- Commands: `go build ./... && go vet ./... && go test -race ./...` (macOS, and Linux in
  `golang:1.27` with `--init`); `make verify-gofmt`; `hack/verify/boilerplate.sh`; the `ci.yaml`
  Python steps; `pytest integrations/openhands/tests` and
  `ruff check integrations/openhands examples/openhands` in `$VENV`; `gh pr checks 14 --required`.
- Expected: all pass; the OpenHands job and the required CI jobs green; `git merge-tree` with
  `origin/main` is clean.
- Pass rule: all of the above on one commit.
- Evidence: met at `5ffe3fe` (2026-10-26), after merging `main` `e5fd731`. Go build, vet and
  `test -race` on macOS and Linux, gofmt and boilerplate pass. Python client 225 tests (`[dev]`),
  246 (`+tracing`), 265 (`+tracing,metrics`); swebench 12 + 12; NeMo Gym 50; OpenHands 68 passed, 1
  skipped (the gated e2e test); ruff clean. GitHub checks green. #14 merged 2026-10-28.

## OH-2: Upstream example 17, live

- Setup: `$BASE` registered; the scripted LLM in
  [`examples/openhands/scripted_llm.py`](../../../examples/openhands/scripted_llm.py) (D-2).
- Commands:
  1. `diff` upstream
     `software-agent-sdk/examples/02_remote_agent_server/17_convo_with_agent_sandbox_server.py`
     (v1.55.0) against `examples/openhands/convo_with_ate_env.py`.
  2. Run `convo_with_ate_env.py` against `$API` with `$TOKEN` and `$OHKEY`, once on a task image and
     once on the base image.
  3. In the same run: write a marker file, `pause()`, check at once that the environment is
     `SUSPENDED` (`ate-env get` right after `pause()` returns: the example keeps the conversation
     open, as upstream does, and the SDK's WebSocket reconnect wakes the environment about 1 s
     later; to keep it suspended, close the conversation before `pause()` and reattach it after
     `resume()`), `resume()`, read the marker, send a second message.
- Expected: the diff touches only the imports and the workspace construction; the conversation
  finishes; the marker survives; at exit the environment is deleted.
- Pass rule: all expected results, and no leak.
- Evidence: met at `00e697e` (combined state 3, 2026-10-27). Task image `python:3.12-slim` 22.0 s,
  base image 23.1 s; second turn after pause and resume; marker survives `SUSPENDED` (pause 2.1 s)
  to `RUNNING` (resume 0.8 s); the `with` body is AST-identical to upstream (one comment line
  differs); no leak. Fixes found on the way: F-AC2-1 (#135), F-AC2-2 (#135), F-3 (#134).

## OH-3: agent-sandbox-rl OpenHands rollout, live

- Setup: `$BASE` registered; two digest-pinned task images with glibc 2.31 or newer
  (`python:3.12-slim` and `ubuntu`).
- Commands: copy agent-sandbox's `examples/agent-sandbox-rl/examples/run_openhands_fleet.py`; change
  only its imports to `ate_env_openhands.agent_sandbox_rl`; run it against `$API` with 8 tasks over
  the 2 images, concurrency 4, once as a smoke run (commands) and once with a conversation for each
  task.
- Expected: the import diff is the only diff; all 8 tasks finish; each handle is released; the warm
  pools shrink back after the run.
- Pass rule: 8 of 8 tasks finish, and no leak.
- Evidence: met at `00e697e` (#136 at `6632c83`, 2026-10-27). Upstream file byte-identical to the
  earlier copy, diff only in the 2 imports. Smoke 8/8 in 13.6 s; conversation 8/8 `FINISHED` over
  the event WebSocket with the token required, 35.4 s. One warm pool of 4 for each image served all
  8 tasks; nothing left. An empty or unknown strategy raises upstream's `ValueError`; the token is
  masked in `repr`, `model_dump()`, `model_dump_json()` and validator errors. Fixes: F-AC3-1 to
  F-AC3-4 (#136).

## OH-4: R2E-Gym episode, live

- Setup: R2E-Gym installed from its checkout into `$VENV`; two instances whose images run the layer
  (Debian or Ubuntu bases) and grade offline (F-AC4-3).
- Commands: for each instance: `fleet.acquire(Task(id, image))`, `make_fleet_repo_env(handle)`,
  apply the gold patch, reward with clean grading through `fresh_eval_env`; then the same with the
  empty patch; `fleet.release` for each handle.
- Expected: gold patch reward 1.0, empty patch reward 0.0, for both instances.
- Pass rule: 4 of 4 rewards equal the reference (the dataset's ground truth, see
  [decisions.md](./decisions.md)), and no leak.
- Evidence: met at `00e697e` (#137 at `747b0da`, 2026-10-27). `django__django-11099` and
  `sympy__sympy-20590`: gold 1.0, empty 0.0 (4/4); the django empty patch fails 2 of 22 tests, gold
  passes 22; 172 s in total; all 6 environments gone. The copy-timeout and list-environment paths
  are covered by hermetic tests only. Fixes: F-AC4-1, F-AC4-2 (#137).

## OH-5: Layer published (out of scope)

- Out of scope since 2026-11-09 (D-5): the project publishes no OpenHands image. The layer stays a
  Dockerfile that users build into their own registry
  ([integrations/openhands README, section 2](../../../integrations/openhands/README.md#2-build-the-layer)).
  #295 removed the layer from `release.yaml`, `docs/release.md` and the release tooling.
- The criterion as written: `docker buildx imagetools inspect <layer ref>` shows `linux/amd64` and
  `linux/arm64`; `cosign verify` passes; the README pins the digest; the layer starts on
  `python:3.12-slim` and on one SWE-bench image.
- v0.1.0 (2026-11-07) published a layer image before #267's re-lock; it gets no updates.

## OH-6: Caller token required

- Setup: ate-env-api runs with `-auth-token-file`.
- Commands: an `AteEnvWorkspace` with `api_token=$TOKEN`: one command, one file write and read, and
  a `RemoteConversation` that receives its events over the WebSocket; the same requests without the
  token; a probe daemon in the environment that logs the method, path, query and headers of each
  request it receives; raw requests through the port proxy in the header form and the path form.
- Expected: with the token, all work and events arrive; without it, the proxy answers 401 before it
  dials; the daemon never sees `X-Env-Authorization`, the caller's `Authorization`, the token or a
  port capability.
- Pass rule: all expected results.
- Evidence: met at `f06f1dc` (combined state, 2026-10-27), 20 of 20 checks. Command exit 0; file
  content identical; `ConversationStateUpdateEvent`, `SystemPromptEvent` and `MessageEvent` over the
  WebSocket, with a port capability in the workspace host and no token. Proxy: 200 with the token in
  either header, 401 without or with a wrong token, 401 for a raw token as a capability and for a
  capability on a non-upgrade request, 400 for a capability next to another credential. The daemon
  received only the four accepted requests and none of the credentials; a dump of the sandbox files
  and the actor's container log had 0 hits. Fixes: F-2 (#131).

## OH-7: Performance next to agent-sandbox

- Setup: the test cluster above (35 environments at most at once); `$BASE`; images pinned by digest.
- Commands: warm acquire (pool replicas at least the concurrency), 100 acquires; cold create from a
  new image, 10 images; contended creates, target 256 with group size 16. Record the cluster, node
  shapes and Substrate version.
- Expected: the runs finish with at most 1 % infrastructure errors.
- Pass rule: the table exists next to agent-sandbox's numbers. No threshold.
- Evidence: met at `bcabb35` (combined state 2, 2026-10-27), Substrate v0.6.0.

| Path                                      | ate-env                                                                          | agent-sandbox                  |
| ----------------------------------------- | -------------------------------------------------------------------------------- | ------------------------------ |
| Warm acquire, n=100, concurrency 16       | `acquire()` p50 0.098 s; to first command p50 1.62 s, p95 2.26 s; 0/100 errors   | claim to Ready p50 0.23-0.32 s |
| Cold create, 10 new images, one at a time | to first command p50 23.0 s, max 26.0 s; 0/10 errors                             | cold claim 10-55 s, quiet      |
| Contended, 256 creates, 16 images x 16    | images with golden snapshots: p50 45.3 s, p95 83.0 s; 0/256 errors               | contended p50 228 s            |
| Contended, new images                     | 16 on one image: p50 27.9 s, 0 errors; 32 on two images: 32/32 crashed (F-AC7-1) | —                              |
| `AteEnvWorkspace`, baked image, n=3       | to first command 3.2-3.5 s                                                       | —                              |

- After the fixes (#139, #140, #141; 2026-10-27, `389f428`): 32 creates on 2 new images 0/32 crashed
  (p50 39.5 s, max 41.2 s); 32 on the two OH-7 images 0/32; 64 on 4 new images 0/64 (two waves over
  capacity, max 78.7 s with the queue). Each boot under load took over 30 s (min 31.4 s) and under
  120 s, the new wakeup-probe timeout.
- No leak after cleanup. The 256 run is 256 concurrent create requests, not 256 running
  environments, because the cluster runs 35 at most.

## OH-8: Docs

- Setup: the merged heads of the plan pull requests.
- Commands: a reviewer's doc review of `integrations/openhands/README.md`,
  `examples/openhands/README.md` and `docs/security/threat-model.md` against the code.
- Expected: the READMEs match the code; the threat model covers the OpenHands points (the session
  key readable through `GetActorTemplate`, the agent-server checks only the session key, the
  WebSocket capability); docs reference only merged code.
- Pass rule: the doc review has no blocking finding.
- Evidence: the review passed 2026-10-27. Round 2: 16 of 18 findings fixed, the rest nits; no
  blocking or before-merge finding left. #268 later added `/proc/<pid>/environ` and snapshot memory
  to the threat model.
- Drift found on 2026-11-09 (`main` `27d4bfd8`) and fixed by #345 (`40d7ef88`):
  `integrations/openhands/README.md` called the live R2E-Gym episode "the acceptance step still
  open" (met, OH-4); it said that a failed constructor deletes only what it created, while a failed
  create leaves its environment with `delete_on_exit=False`, and
  `AteEnvWorkspace(env_id=..., delete_on_exit=True)` deletes the attached environment when the
  constructor fails after the attach (`cleanup()` in `workspace.py`).
  `docs/security/threat-model.md` said that the repository has published no release (v0.1.0 shipped
  2026-11-07) and described the image `USER` change (Substrate `5d226a50`) as a future bump, while
  `274605f1` (#254) carries it. Each of these four statements is correct on `main` at `40d7ef88`.

## OH-9: Merged

- Expected: the plan pull requests are approved by a reviewer other than the author and
  squash-merged; CI is green on `main` after each merge.
- Pass rule: all merged.
- Evidence: met 2026-11-02, `main` `f46ae9c`. #14 (`e0914539`), #128, #129, #130, #131, #134, #135,
  #136, #137, #138, #139, #140, #141, #142, #143, each with an approval. Follow-ups #265, #267, #268
  merged 2026-11-08 and #295 on 2026-11-09.

## OH-10 and OH-11 (stretch, D-4)

- OH-10: the Tunix plan tracks this run as `TX-14` and `TX-16` (#146). A branch of `google/tunix`
  with `sandbox_backend: {agent-sandbox,substrate}` in `examples/deepswe`; one r2egym-scaffold
  episode (no training step) against `$API` gives the OH-4 reward for the same instance and patch.
  Pass rule: the reward matches. Not started.
- OH-11: a draft pull request to `OpenHands/software-agent-sdk` with
  `openhands.workspace.AteEnvWorkspace` and an example. With D-5 it documents building the layer; it
  ships no image. Pass rule: the draft exists. Not started.

## OH-12: Live regression of merged `main`

- Setup: the test cluster with ate-env-api, the guest and the templates built from current `main`.
  `oh-agent-server` registered again by `examples/openhands/demo.sh` with `--sidecar-env` (#268).
- Commands and expected:
  1. `AteEnvWorkspace`: a command, a file upload and download, a `RemoteConversation` event over the
     WebSocket with the caller token required; the derived template has a wakeup-probe
     `timeoutSeconds` of 120.
  2. Crash fail-fast: a raw request through the port proxy to a crashed environment gets 410 with
     `X-Env-State: CRASHED` in about 5 s; `AteEnvWorkspace(env_id=...)` raises in under 15 s;
     `ate-env delete`, then 404. WF-2 covers the guest-call side. Two blockers on `main` for the
     delete: Substrate refuses `DeleteActor` on a `CRASHED` actor (`FailedPrecondition`, the
     `DeleteVolumes` prerequisite; the `deleteWarmProbe` comment in
     `internal/apiservice/placement.go` records it), and the port proxy answers from a 2 s state
     cache (`stateCacheTTL` in `internal/portproxy/portproxy.go`), thus a request within 2 s of a
     delete that passed can still get 410 `CRASHED`. Record what the run shows for both.
  3. Slow first wake on a never-pulled image: 503 with `Retry-After: 1` and `X-Env-State`, then 200.
  4. Sidecar-only key: a command started through ate-env-api does not see `OH_SESSION_API_KEYS_0`
     (demo.sh checks it), and the agent-server answers 401 without the key and 200 with it.
  5. `ate-env create --help` with a sentinel `SUBSTRATE_ENV_AUTH_TOKEN` does not print it (the root
     command registers no `--auth-token` flag; each subcommand does).
  6. No leak; the token and the session key appear 0 times in the logs.
- Pass rule: all six.
- Evidence: not run. Checks 2 and 3 passed on branch heads before #139 merged (2026-10-27: 410 in
  5.30-5.36 s, `AteEnvWorkspace` raises after 5.38 s; slow first wake 503 at 10.3 s, then 200), and
  check 5 is the #143 fix; none was run on merged `main`.

## OH-13: Substrate `274605f1`

- Setup: the test cluster on Substrate v1.0.0, which has the same runtime code as `274605f1` (`main`
  pins v1.0.0 since #419 and pinned `274605f1` in #254), ate-env from `main`.
- Commands: the OH-2, OH-3, OH-4 runs and OH-12.
- Expected: unchanged results. Watch for the tmpfs `/tmp` and `/dev/shm` mounts (Substrate #3533)
  under the agent-server and R2E-Gym (copy targets, temp files, size), and the `capabilities.add`
  restriction and nodev mounts (Substrate #3580) for the guest and the layer.
- Pass rule: all four criteria pass.
- Evidence: not run. The test cluster runs `475f49b0`.

## OH-14: Session key not readable in the environment (follow-up)

- State on `main`: since #268, commands started through ate-env-api do not get the key in their
  environment. Code that runs as the same user can still read it from `/proc/<pid>/environ` of the
  guest, PID 1 and the agent-server, and any ate-env-api caller can `ReadFile` those paths. The
  [threat model](../../security/threat-model.md) states it.
- Options: `prctl(PR_SET_DUMPABLE, 0)` in the guest after it takes the sidecar environment, plus a
  small launcher for the agent-server (needs a gVisor check); or a separate uid for the
  agent-server.
- Pass rule: from a command in the environment, and through `ReadFile`, no path yields the key; the
  agent-server still accepts it.
- Evidence: none yet; waits for the owner's choice.

## Lost sandbox

A lost sandbox is an environment that is crashed, deleted, being deleted, or unreachable.
`AteEnvWorkspace` classifies lost-sandbox responses and transport failures on its shared HTTP client
and in `_wait_for_health`, raising `SandboxStartError` (`reason == "crashed"`) or
`SandboxUnavailableError` (`retryable=True`) with zero retries across workspace methods and
`RemoteConversation` calls. Cleanup calls (`release_runtime` and `RemoteConversation.close`) ignore
lost-sandbox errors so teardown never masks the original failure.

`hypothesis` is in the `test` extra of `integrations/openhands/pyproject.toml`.

| ID    | Criterion                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | Status     | Tests                                                                                                                                                                                                                                                                                                                                                                                                                      |
| ----- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| OH-15 | Every HTTP call through the workspace's shared client (command execution, file upload, file download, async command calls, git calls, setup helpers, and conversation requests) raises `SandboxStartError` (with `reason == "crashed"`) or `SandboxUnavailableError` (`retryable=True`) on a lost sandbox. Workspace catch-all methods (`execute_command`, `file_upload`, `file_download`, `_get_secret_value`, `_call_skills_api`, and `AteEnvWorkspace._check_versions`) let that error escape instead of returning a failed result, empty default, or suppressed warning. On `RemoteConversation` calls, `openhands-sdk` 1.55.0 wraps non-httpx errors in `ConversationRunError` with the `SandboxStartError` or `SandboxUnavailableError` attached as `__cause__`. In-guest command failures and timeouts stay results.                                                                                                                                                                                                                                                                                                                                                                                             | met (#198) | `test_oh15_shared_client_and_workspace_methods_raise_infrastructure_error`, `test_oh15_check_versions_propagates_infrastructure_error`, `test_oh15_remote_conversation_attaches_infrastructure_error_cause`, `test_oh15_in_guest_failure_and_timeout_stay_results` in `test_workspace.py`                                                                                                                                  |
| OH-16 | HTTP 410 and responses with `X-Env-State` set to `CRASHED` map immediately to `SandboxStartError` (`reason == "crashed"`, `retryable=True`) with zero retries. Responses with `X-Env-State` set to `DELETING` and dropped HTTP connections or peer transport errors (`httpx.NetworkError` and `httpx.RemoteProtocolError`, excluding fatal TLS errors) map immediately to `SandboxUnavailableError` (`retryable=True`) without waiting on a control-plane read, matching Harbor and uni-agent. Read timeouts (`httpx.TimeoutException`) of a live agent-server, fatal TLS handshake and certificate errors, and client protocol errors (`httpx.LocalProtocolError`, `httpx.UnsupportedProtocol`) stay unwrapped non-infrastructure errors.                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | met (#198) | `test_oh16_port_proxy_crashed_and_deleting_fail_fast`, `test_oh16_dropped_connection_raises_sandbox_unavailable_immediately`, `test_oh16_read_timeout_of_live_agent_server_stays_timeout`, `test_client_protocol_errors_propagate_unwrapped`, `test_oh24_fatal_tls_errors_propagate_unwrapped_on_shared_client` in `test_workspace.py`; `test_oh24_fatal_tls_error_on_shared_client_is_not_misclassified` in `test_tls.py` |
| OH-17 | Ambiguous `text/plain` HTTP 404, 503, 502, or 504 responses and empty-body HTTP 500 responses (`(*Proxy).modifyResponse` in `internal/portproxy/portproxy.go`) check control-plane state with a timeout bounded by `STATE_READ_TIMEOUT` (5 s), sharing one in-flight read across concurrent callers and caching confirmed final states on the transport. A state of `CRASHED` raises `SandboxStartError` (`reason == "crashed"`), and `DELETING` or `NotFound` raises `SandboxUnavailableError`. When the state read fails, times out at the full `STATE_READ_TIMEOUT` budget, or returns a non-final state (`RUNNING` or waking, including a dead guest until #140 adds a liveness probe), the original HTTP response passes through unchanged and further control-plane reads on ambiguous responses are throttled for `STATE_CHECK_INTERVAL` (5 s). A timeout under a caller-shortened budget (`< STATE_READ_TIMEOUT`) does not arm the 5 s throttle, and a concurrent waiter with a larger budget retries the read once within its remaining time. Agent-server JSON errors and waking HTTP 503 responses with `X-Env-State` set to `SUSPENDED` or `RESUMING` pass through unchanged with zero control-plane reads. | met (#198) | `test_oh17_ambiguous_statuses_and_empty_500_confirm_state_within_timeout`, `test_oh17_state_read_failure_or_running_passes_response_through`, `test_state_read_bounds_timeout_and_throttles_non_final_checks`, `test_oh17_concurrent_state_reads_share_one_rpc`, `test_oh17_short_timeout_leader_does_not_poison_long_waiters` in `test_workspace.py`                                                                      |
| OH-18 | The startup and resume health wait (`_wait_for_health`) raises `SandboxStartError` (with `reason == "crashed"`) or `SandboxUnavailableError` instead of `RuntimeError` when the environment crashes, is deleting, or no longer exists.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | met (#198) | `test_oh18_health_wait_raises_infrastructure_error_on_lost_sandbox`, `test_oh18_health_wait_checks_state_before_timeout` in `test_workspace.py`                                                                                                                                                                                                                                                                            |
| OH-19 | `AteEnvWorkspace` overrides or guards `release_runtime` so a cleanup `DELETE` call on a lost sandbox is ignored instead of masking the original infrastructure error. A regression test verifies that `RemoteConversation.close()` (which already ignores `DELETE` exceptions in `openhands-sdk` 1.55.0) continues to ignore a lost sandbox.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | met (#198) | `test_oh19_release_runtime_ignores_lost_sandbox`, `test_oh19_remote_conversation_close_regression_ignores_lost_sandbox` in `test_workspace.py`                                                                                                                                                                                                                                                                             |
| OH-20 | Across every combination of error type, HTTP status (including empty-body HTTP 500), `X-Env-State`, content-type, control-plane state, exit code, and timeout on workspace calls, every confirmed lost-sandbox fault raises `SandboxStartError` (with `reason == "crashed"` on `CRASHED`) or `SandboxUnavailableError` with zero retries on a crashed environment, while agent-server JSON errors, waking 503 responses, failed state reads, live agent-server read timeouts (`httpx.TimeoutException`), in-guest non-zero exits, and command timeouts stay non-infrastructure outcomes.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | met (#198) | `test_oh20_prop_error_classification_invariants` (Hypothesis) in `test_workspace.py`                                                                                                                                                                                                                                                                                                                                       |
| OH-21 | `integrations/openhands/README.md` documents `SandboxStartError` and `SandboxUnavailableError`, notes that `RemoteConversation` surfaces them as `ConversationRunError.__cause__`, and states that in-guest command failures and timeouts stay results.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 | met (#198) | docs: `integrations/openhands/README.md`                                                                                                                                                                                                                                                                                                                                                                                   |

## TLS to the port proxy

Plan: caller-auth PR I1 ([authentication.md](../caller-auth/authentication.md), "Pull requests" item
4), before the manifest default turns TLS on (`CA-22`). It uses `ate_env_rl.tls_context_from_env`
(`CA-42`). Tests run against the fake ate-env-api and port proxy serving TLS with a test CA's
certificate for `ate-env-api.ate-env.svc` at `https://127.0.0.1:<port>`.

| ID    | Criterion                                                                                                                                                                                                                                                                                                                                                            | Status      | Tests                                                                                                                                                                                                                                                                                      |
| ----- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| OH-22 | With `https://` in `proxy_url` (or `api_url`), the health wait, `alive` and the SDK's REST client use a fresh `tls_context_from_env` context per httpx client (`SUBSTRATE_ENV_TLS_CA_FILE`, `SUBSTRATE_ENV_TLS_SERVER_NAME`, `SUBSTRATE_ENV_TLS_CLIENT_CERT`); without `https://` and the variables, plaintext behavior is unchanged.                                | met by #177 | `test_oh22_https_port_proxy`, `test_oh22_client_certificate`, `test_oh22_plaintext_stays_plaintext`, `test_oh22_rest_client_matches_the_sdk_client` in `test_tls.py`                                                                                                                       |
| OH-23 | With `https://` and without `SUBSTRATE_ENV_TLS_*`, the health wait, `alive` and the SDK's REST client verify against Python's default system roots instead of `certifi`.                                                                                                                                                                                             | met by #177 | `test_oh23_https_without_vars_uses_system_roots` in `test_tls.py`                                                                                                                                                                                                                          |
| OH-24 | A TLS handshake that a retry cannot fix (unverified server certificate, `https://` to a plaintext listener, or a refused or expired client certificate alert) stops the health wait at once with `ConnectionError`, and the workspace deletes the environment it created.                                                                                            | met by #177 | `test_oh24_certificate_that_does_not_verify_stops_the_wait`, `test_oh24_https_to_a_plaintext_proxy_stops_the_wait`, `test_oh24_expired_client_certificate_stops_the_wait` in `test_tls.py`                                                                                                 |
| OH-25 | A `SUBSTRATE_ENV_TLS_*` variable with a plaintext `api_url` or `proxy_url`, a TLS file that does not load (at construction or on `alive`), or `SUBSTRATE_ENV_TLS_CLIENT_CERT` together with `api_token` raises `ValueError`; checks at construction run before creating an environment.                                                                              | met by #177 | `test_oh25_tls_variable_with_a_plaintext_proxy_url`, `test_oh25_tls_variable_with_a_plaintext_api_url`, `test_oh25_bad_tls_file_fails_before_the_create`, `test_oh25_client_certificate_with_api_token_fails_before_create`, `test_oh25_alive_raises_on_missing_tls_file` in `test_tls.py` |
| OH-26 | Known limit: the SDK's event WebSocket uses `websockets.connect(ws_url)` with Python's default TLS context (`SSL_CERT_FILE` / `NIX_SSL_CERT_FILE`, checks the URL's host, sends no client certificate), and `integrations/openhands/README.md` documents the TLS variables, system-roots default, certificate rotation, `port_url()` TLS setup, and WebSocket limit. | met by #177 | `test_oh26_conversation_websocket_uses_the_default_context` in `test_tls.py`; docs: `integrations/openhands/README.md`                                                                                                                                                                     |
| OH-27 | The shared gRPC client cache in `_runtime.py` is keyed by `(api_url, api_token, SUBSTRATE_ENV_TLS_*)` (stripped), so changing a `SUBSTRATE_ENV_TLS_*` variable in-process does not reuse a channel opened with earlier TLS settings.                                                                                                                                 | met by #177 | `test_oh27_grpc_client_cache_respects_tls_env` in `test_tls.py`, `test_tls_env_vars_are_part_of_the_cache_key` in `test_runtime.py`                                                                                                                                                        |

## Liveness

Currently, `AteEnvWorkspace.alive` asks the agent-server for `/health` through the port proxy. That
check does not show a sandbox that was replaced or that cold-booted on a resume, because the new
agent-server answers too (#140). The probe of #140 does not replace it. The probe asks
`ate-env-guest`, which still answers while the agent-server hangs or restarts. Thus `alive` needs
both checks.

The workspace holds no `Env`. It takes a client for each call, so that a change of the TLS settings
takes effect (`OH-27`). Thus it calls `Client.probe` (`AE-28`) and keeps the identity itself, with
the rule of `AE-29`.

`OH-17` leaves a dead guest behind a `RUNNING` actor to #140. `OH-30` closes that. A crashed
environment keeps `SandboxStartError`, and a deleting or missing environment keeps
`SandboxUnavailableError`. We do this because `OH-16` maps proxy headers and dropped connections to
those errors without a probe, so `OH-30` keeps one error type per failure across `OH-16` to `OH-18`
and uses `SandboxLostError` only for the new probe verdicts (`"replaced"`, `"restarted"`, and
`"unreachable"`).

| ID    | Criterion                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | Status            | Tests                                                                                                                                                                                                                                                                                                                                                                                                              |
| ----- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ----------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| OH-28 | `AteEnvWorkspace.alive` first checks the TLS settings, so the errors of `OH-25` are raised as today. It then probes with `Client.probe` and a deadline of 5 s, and answers false with no `/health` request when the status is `CRASHED` or `DELETING`, the environment is `NotFound`, the guest is `GUEST_PROBE_UNREACHABLE`, the identity differs from the kept one (`OH-29`), or the probe fails with a client error or `TimeoutError`. A `ValueError` of the TLS settings of `api_url` during the probe is raised, and a `RuntimeError` from calling on the shared loop thread is raised. Otherwise it returns the `/health` answer, as today, also for a suspended workspace, which that request wakes as today. When the server answers `Unimplemented`, `alive` is the `/health` answer alone.                                                                                                                                                                                                                                                                                                                                                                                                                                                   | open (issue #140) | `test_oh28_alive_needs_probe_and_health`, `test_oh28_alive_false_skips_health`, `test_oh28_alive_false_on_identity_change`, `test_oh28_alive_false_on_probe_error` (including `TimeoutError`), `test_oh28_alive_unimplemented_uses_health` in `test_workspace.py`, `test_oh28_alive_tls_error_raised_before_probe`, `test_oh28_alive_api_url_tls_error_is_raised` in `test_tls.py`                                 |
| OH-29 | The workspace keeps the first `uid` and the first non-empty guest boot ID that its probes return, recording `guest_boot_id` only when no `uid` is kept yet or `uid` matches the kept one (`AE-29`). A copy of the workspace (`model_copy()` and `model_copy(deep=True)`) keeps them. After its first health wait succeeds, the workspace probes once, with a deadline of 10 s, to record them. A probe that fails does not fail the start, and the first later probe records them. `resume` does not record them again, so a cold boot on that resume shows in `alive`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | open (issue #140) | `test_oh29_start_records_identity`, `test_oh29_start_ignores_probe_failure`, `test_oh29_copy_keeps_identity` (including `model_copy(deep=True)`), `test_oh29_resume_keeps_identity` in `test_workspace.py`                                                                                                                                                                                                         |
| OH-30 | The state check of `OH-17` is a probe (`Client.probe`), bounded by the `OH-17` budget (`min(STATE_READ_TIMEOUT, req_read)` when the request sets a read timeout, else `STATE_READ_TIMEOUT`, which is above the 3 s of `ProbeRunningBudget`). `CRASHED`, `DELETING` and `NotFound` raise as in `OH-17`. Then a `uid` that differs from the kept one raises `SandboxLostError` with `reason` `"replaced"` (even when `guest_boot_id` also differs, matching `FL-92`), a `guest_boot_id` that differs raises it with `"restarted"`, and a status of `RUNNING` with `GUEST_PROBE_UNREACHABLE` raises it with `"unreachable"`. Confirmed lost results (`"replaced"`, `"restarted"`, and `"unreachable"`) are cached in `_LostSandboxTransport._final_state`, matching the final states of `OH-17`. The other results of `OH-17` do not change. With `req_read` below `ProbeRunningBudget` (3 s), the probe times out before the server answers `GUEST_PROBE_UNREACHABLE`, so the response passes through and the throttle stays off (`OH-17`). When the server answers `Unimplemented`, the check falls back to the state read of `OH-17` within that same `OH-17` budget (`min(STATE_READ_TIMEOUT, req_read)`), keeping the short-timeout rule of `OH-17`. | open (issue #140) | `test_oh30_dead_guest_behind_running_raises_lost` (including caching `"unreachable"` in `_final_state`), `test_oh30_replaced_or_restarted_raises_lost` (including `uid` beating `guest_boot_id`), `test_oh30_crashed_and_deleting_win_over_identity`, `test_oh30_other_states_as_oh17`, `test_oh30_unimplemented_reads_state` (including a request read timeout below `STATE_READ_TIMEOUT`) in `test_workspace.py` |
| OH-31 | `integrations/openhands/README.md` documents the two checks of `alive` and what each one shows, that `alive` takes up to 10 s, wakes a suspended workspace, and raises `RuntimeError` when called on the shared loop thread (`OH-28`), `SandboxLostError` on a failed call, that a request read timeout below `ProbeRunningBudget` (3 s) hides a dead guest behind a `RUNNING` actor (`OH-30`), that a fleet caller marks a handle for delete with `handle.is_alive` (`FL-95`), which `alive` does not do, and that an identity that the start could not record is recorded by the first later probe.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | open (issue #140) | docs: `integrations/openhands/README.md`                                                                                                                                                                                                                                                                                                                                                                           |

## Base template setup

Decision D-5 leaves the OpenHands runtime layer unpublished, so operators build
`integrations/openhands/layer` and register the `oh-agent-server` base template themselves (issue
#230). `integrations/openhands/hack/setup.sh` puts both steps behind one supported command under
`integrations/`, matching `integrations/e2b/hack/base-template.sh` and keeping `cmd/ate-env` free of
framework-specific settings and subprocess calls. Decision D-5 stays unchanged.

| ID    | Criterion                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | Status     | Tests                                                                                                                                                                                                                                                                                                                                    |
| ----- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| OH-32 | With `--layer-repo`, `integrations/openhands/hack/setup.sh` reads the pinned `openhands-agent-server` version from `integrations/openhands/layer/requirements.in`, runs `docker buildx build --push --provenance=false --sbom=false --build-arg AGENT_SERVER_VERSION=<version> -t <repo>:<version> --metadata-file <file> <layer-dir>` with build stdout redirected to stderr, defaults `--platform` to `linux/amd64,linux/arm64`, supports single-arch `linux/amd64` and `linux/arm64`, reads and validates `containerimage.digest` (`sha256:<64 lowercase hex>`), renders the `oh-agent-server` base template (`--cpu 2`, `--memory 4Gi`, pinned `debian:bookworm-slim` `--rootfs-image`, `--layer oh=<repo>@<digest>=/opt/oh`, `--sidecar` and `--sidecar-readyz` on `--port`, `--sidecar-env OH_SESSION_API_KEYS_0=<key>`) via `ate-env manifest template`, and pipes it to `kubectl-ate create actor-template -f -`.                                                                                                                                                                    | met (#259) | `test_oh32_build_and_register_defaults`, `test_oh32_single_arch_platform_and_host_port_repo` in `test_setup.py`                                                                                                                                                                                                                          |
| OH-33 | With `--layer-image <repo>@sha256:<64 lowercase hex>`, `setup.sh` skips the build and requires neither `docker` nor `python3` on `PATH`. With `--print-manifest`, it writes only the `ActorTemplate` YAML to stdout (still building and pushing when `--layer-repo` is set, keeping build and status output on stderr) and neither calls nor requires `kubectl-ate`. `--port` defaults to `8000` and rejects `0`, `80`, non-numeric values, leading zeros, and values above `65535` (including 64-bit integer overflow inputs). `setup.sh` stops parsing its own options at `--` or the first unrecognized flag and forwards remaining arguments to `ate-env manifest template` after the defaults so single-value flags override and repeatable flags append; an explicit empty or trailing bare `--rootfs-image` is rejected.                                                                                                                                                                                                                                                              | met (#259) | `test_oh33_layer_image_skips_build_without_docker_or_python`, `test_oh33_print_manifest_skips_kubectl_and_keeps_stdout_clean`, `test_oh33_port_override_and_validation`, `test_oh33_passthrough_flags_override_and_append` in `test_setup.py`                                                                                            |
| OH-34 | `setup.sh` reads the session key from `OH_SESSION_KEY` or `--session-key-file` (the explicit flag wins over the environment variable, including a literal `-` filename), trims surrounding whitespace, unsets `OH_SESSION_KEY` and any inherited export attribute on `session_key`/`raw_key` before spawning child processes, rejects a missing, empty, whitespace-only, multiline, NUL-byte, or unreadable key, rejects `--session-key` without printing its value, never prints the key in `--help`, status output, or error messages, and passes the key only as `--sidecar-env OH_SESSION_API_KEYS_0=<key>`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | met (#259) | `test_oh34_session_key_sources_and_precedence`, `test_oh34_session_key_not_exported_to_children`, `test_oh34_session_key_validation_and_redaction`, `test_oh34_help_never_prints_session_key` in `test_setup.py`                                                                                                                         |
| OH-35 | Before calling `docker buildx build`, `setup.sh` validates `--layer-repo` vs. `--layer-image` (mutually exclusive, one required; both reject leading `-`, whitespace, `=`, extra `@`, and empty path segments; `--layer-repo` also rejects tags while allowing registry host ports), rejects duplicate `setup.sh` value flags, rejects pass-through `-h*`/`--help`/`--help=*`, validates `--platform` (rejected with `--layer-image`, outside `linux/amd64`/`linux/arm64`, empty segments, or duplicates), the session key, required binaries, the `openhands-agent-server` pin in `layer/requirements.in`, and runs a pre-build `ate-env manifest template` check with a placeholder layer digest and placeholder session key (requiring non-empty output); any failure exits non-zero without calling `docker` or `kubectl-ate`. A failing `docker buildx build`, a missing, invalid, or unreadable `containerimage.digest`, or a failing, empty, or whitespace-only `ate-env manifest template` render exits non-zero without calling `kubectl-ate` and cleans up the metadata temp file. | met (#259) | `test_oh35_rejects_invalid_arguments_before_build`, `test_oh35_preflight_template_failure_blocks_docker_build`, `test_oh35_docker_failure_and_bad_requirements_abort_cleanly`, `test_oh35_missing_or_invalid_digest_blocks_kubectl`, `test_oh35_missing_required_binaries`, `test_oh35_render_failure_blocks_kubectl` in `test_setup.py` |
| OH-36 | `integrations/openhands/README.md` documents `hack/setup.sh` (including `--layer-repo`, single-arch `--platform linux/amd64`, `--layer-image`, `OH_SESSION_KEY` / `--session-key-file`, `--print-manifest`, and pass-through flags), notes that `ate-env manifest template` still receives the session key in its argument list, and keeps the manual build and registration sections.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       | met (#259) | docs: `integrations/openhands/README.md`                                                                                                                                                                                                                                                                                                 |
