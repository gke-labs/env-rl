# Example: OpenHands on ate-env

Scripts that use the [`integrations/openhands`](../../integrations/openhands) package: OpenHands'
own agents and tools against the agent-server that a runtime layer mounts into any task image.
The [package README](../../integrations/openhands/README.md) covers installation, the layer and the
base template; these scripts assume both.

| file | what it is |
|---|---|
| [`convo_with_ate_env.py`](convo_with_ate_env.py) | OpenHands' agent-sandbox example 17 with the workspace line changed |
| [`codeact_agent.py`](codeact_agent.py) | OpenHands' CodeAct agent in an existing environment, with a model or `--scripted` |
| [`scripted_llm.py`](scripted_llm.py) | a stand-in model that replays a fixed CodeAct trajectory, for runs without a model |
| [`run_trajectory.py`](run_trajectory.py), [`oh_tool.py`](oh_tool.py), [`trajectories/`](trajectories) | executes a CodeAct trajectory from outside and records the observations |
| [`demo.sh`](demo.sh) | registers the base template and drives the agent-server over HTTP or HTTPS, one environment per image |
| [`_common.py`](_common.py) | `attach(env_id)`: an `AteEnvWorkspace` on an existing environment, from `API`, `API_TOKEN`, `ATESPACE`, `PORT`, `SESSION_KEY`, `WORKDIR` |

```bash
pip install ./clients/python './integrations/openhands[examples]'   # from the repository root
```

## TLS

The default address `127.0.0.1:7777` is a port-forward to a deployment made with
`ate-env manifest --api-tls=off`. The default deployment (`--api-tls=podcert`) serves TLS with a
certificate for `ate-env-api.ate-env.svc`. Write its trust bundle to `ca.pem` as in the
[top-level README](../../README.md), and export `SUBSTRATE_ENV_TLS_CA_FILE=$PWD/ca.pem`. The
address depends on the script:

| script | address | also set |
|---|---|---|
| `demo.sh`, `run_trajectory.py`, `fleet_rollout.py` | `https://127.0.0.1:7777` | `SUBSTRATE_ENV_TLS_SERVER_NAME=ate-env-api.ate-env.svc` |
| `convo_with_ate_env.py`, `codeact_agent.py`, and `fleet_rollout.py` with a `Conversation` | `https://ate-env-api.ate-env.svc:7777`, with that name on `127.0.0.1` in `/etc/hosts` | `SSL_CERT_FILE`: the system roots plus `ca.pem` (on a Python built by Nix, also `NIX_SSL_CERT_FILE`) |

The second group opens the event WebSocket of a `RemoteConversation`. The SDK opens it with Python's
default TLS context, which ignores `SUBSTRATE_ENV_TLS_*` and checks the host in the URL, so
`https://127.0.0.1:7777` fails there. The
[package README](../../integrations/openhands/README.md) has the commands for this setup. The
address is in `API`, or in `SUBSTRATE_ENV_API` for `fleet_rollout.py`.

## A conversation and the CodeAct agent

[`convo_with_ate_env.py`](convo_with_ate_env.py) is OpenHands' agent-sandbox example 17
with the workspace line changed: a command, a conversation, a pause and resume, a second message.
The conversation stays usable across `pause()` and `resume()`, but because it stays open, the
environment does not stay suspended during the pause (see the integration's
[Limits](../../integrations/openhands/README.md#limits)).

```bash
SESSION_KEY=<key> LLM_API_KEY=<key> [LLM_MODEL=<litellm model>] [LLM_BASE_URL=<url>] \
  [ATE_ENV_TEMPLATE=oh-agent-server] [TASK_IMAGE=<repo>@sha256:<digest>] \
  [API=127.0.0.1:7777] [API_TOKEN=<token>] python examples/openhands/convo_with_ate_env.py
```

It creates an environment from `ATE_ENV_TEMPLATE` (default `oh-agent-server`) with `TASK_IMAGE`
(default: the template's image) through ate-env-api at `API`, and deletes it at the end. Set
`API_TOKEN` when ate-env-api runs with `-auth-token-file`. For a deployment with TLS, see
[TLS](#tls): this script and `codeact_agent.py` need `API=https://ate-env-api.ate-env.svc:7777`.

The CodeAct agent, OpenHands' default agent (terminal, file editor, task tracker, finish) running on
the agent-server inside an existing environment:

```bash
SESSION_KEY=<key> LLM_MODEL=<litellm model> LLM_API_KEY=<key> [LLM_BASE_URL=<url>] \
  python examples/openhands/codeact_agent.py my-env "Fix the failing test in /testbed"
```

The agent-server calls the model from inside the environment, so the model endpoint must be reachable
from the actor: allowed by Substrate's egress policy, or served inside the cluster. The model's API
key goes into the sandbox with it (see [Limits](#limits)). `--scripted` needs
no model at all. It starts `scripted_llm.py` inside the environment and points the agent at it; the
agent loop, its tools and the event stream run for real, only the decisions are canned. The script
stops the stand-in model and removes its files when it ends:

```
  task    Inspect this sandbox: report the operating system, the working directory and the top-level…
  action  terminal: {'command': 'head -1 /etc/os-release; echo "cwd: $(pwd)"; ls | head -5; mkdir -p /tmp/codeact-demo', …}
  result  terminal: PRETTY_NAME="Ubuntu 22.04.5 LTS" cwd: / ate bin boot dev etc
  action  file_editor: {'command': 'create', 'path': '/tmp/codeact-demo/hello.txt', 'file_text': 'hello from CodeAct\n'}
  result  file_editor: File created successfully at: /tmp/codeact-demo/hello.txt
  action  terminal: {'command': 'cat /tmp/codeact-demo/hello.txt && wc -c /tmp/codeact-demo/hello.txt', …}
  result  terminal: hello from CodeAct 19 /tmp/codeact-demo/hello.txt
  action  finish: {'message': 'Inspected the sandbox and wrote /tmp/codeact-demo/hello.txt.'}
status: finished after 2.0s
```

## Execute a trajectory from outside

`run_trajectory.py` connects to an environment and executes a CodeAct trajectory there: the tool
calls an agent makes, in OpenHands' vocabulary (`terminal`, `file_editor`, `finish`), as a JSON list
of `{"tool", "args", "thought"}`. Terminal commands go through the agent-server's command endpoint.
File edits go through OpenHands' own `file_editor`, served inside the environment by `oh_tool.py` on
the layer's Python and reached through ate-env-api like the agent-server, so observations read
exactly as the agent sees them, and `undo_edit` works across steps. Each observation is printed and,
with `--out`, recorded next to its call; the file is rewritten after each step. Nothing inside the
environment calls a model: put a model call before each step and this is a client-side agent, with
the model wherever it is reachable.

```bash
SESSION_KEY=<key> python examples/openhands/run_trajectory.py <env> \
  examples/openhands/trajectories/django-11099.json --workdir /testbed --out run.json
```

- Working directory: a terminal step runs in its `cwd`, else in `--workdir` (default `$WORKDIR`,
  else `/`). The image's WORKDIR does not apply, because the script passes a working directory on
  each step; the same holds for `AteEnvWorkspace`'s `working_dir` and the examples' `WORKDIR`.
- Errors: a tool that reports an error (a non-zero exit status, a `file_editor` error) is an
  observation like any other and the run goes on. A step that cannot be executed (a malformed step,
  an unknown tool, an HTTP error, a timeout) is recorded with `"is_error": true, "failed": true`; the
  run stops there unless `--keep-going` is given, and the script exits with status 1.
- `oh_tool.py` requires the session key (below) and is stopped and removed at the end of the run.

On the SWE-bench `django__django-11099` image (username validators accept a trailing newline):

```
[2] thought  Reproduce: $ matches before a trailing newline.
[2] terminal   {"command": "/opt/miniconda3/envs/testbed/bin/python -c \"from django.conf import settings; …
      ASCIIUsernameValidator accepts a trailing newline
      UnicodeUsernameValidator accepts a trailing newline
      [exit 0]
      -> ok in 0.41s
…
[4] thought  Anchor at the true end of string with \Z, in both validators.
[4] file_editor{"command": "str_replace", "path": "/testbed/django/contrib/auth/validators.py", …
      The file /testbed/django/contrib/auth/validators.py has been edited. …
          10	    regex = r'^[\w.@+-]+\Z'
      -> ok in 0.31s
…
[6] thought  Check the reproduction again.
      ASCIIUsernameValidator rejects a trailing newline
      UnicodeUsernameValidator rejects a trailing newline
      -> ok in 0.44s
[7] thought  Run the validator tests.
      Ran 22 tests in 0.208s
      OK
      -> ok in 0.84s
…
9 steps in 5.2s
```

`django-11099-grade.json` is the reward step, run the same way afterwards: it applies SWE-bench's
hidden test change for that instance and runs the target tests with the fix (`OK`) and with the fix
stashed (`FAILED (failures=2)`).

## The HTTP demo

`demo.sh` registers the base template and checks the agent-server over HTTP or HTTPS for a list of
images (`API`, default `127.0.0.1:7777`; see [TLS](#tls)):

```bash
kubectl -n ate-env port-forward deploy/ate-env-api 7777:7777 &
GUEST_IMAGE=<registry>/ate-env-guest@sha256:<digest> \
LAYER_IMAGE=<registry>/oh-agent-server-layer@sha256:<digest> \
IMAGES="docker.io/library/ubuntu@sha256:<digest> docker.io/library/node@sha256:<digest>" \
examples/openhands/demo.sh
```

It also takes `BASE_IMAGE` (the glibc image the base template runs in, default a pinned
`debian:bookworm-slim`), `PORT`, `AGENT_SERVER_ENV` (extra `NAME=VALUE` settings), `COMMAND`,
`WORKDIR`, `API_TOKEN` (when ate-env-api runs with `-auth-token-file`) and `KEEP=1` (leave the
environments up for the SDK scripts); see its header. `SUBSTRATE_ENV_TLS_CLIENT_CERT` is one PEM
file with the certificate chain and the key, and excludes `API_TOKEN`. Before it changes a template,
the demo checks these settings and that ate-env-api answers at `API`. Set `SNAPSHOTS_BUCKET` only on
a cluster with Substrate's `PerTemplateSnapshotLocation` preview gate on, to give the templates a
snapshot location of their own; otherwise the cluster's location applies. It exits 1 if any agent-server did not
answer, did not answer 401 to its call without the key, or if a command that ate-env-api starts in
an environment sees the session key.

Templates are immutable and the session key is in them, also in the per-image templates that
creates derive (`<base>-<12 hex digits of the image digest>`). The demo reuses an existing base
template and its derived templates, and then needs the `SESSION_KEY` they carry; it stops with a
message when the key is missing. It registers the base template only when it does not exist, with
`SESSION_KEY` or a random key that is never printed (set one with `KEEP=1`, so that you can reach the
environments afterwards). `RECREATE=1` deletes the base template and every template derived from
it, with their golden snapshots, and registers it again; use it only for templates that nobody else
uses. The demo hands the session key and the API token to curl in a header file (mode 0600, removed
on exit), not on its command line; the template registration still passes the key in an argument of
`ate-env manifest template`.

The demo registers the key with `--sidecar-env`, thus the guest gives it to the agent-server only,
and the commands that ate-env-api starts in the environment do not inherit it. This needs a
`GUEST_IMAGE` built with `--sidecar-env` support. The template carries the guest flag
`-sidecar-env-required`, which an older guest does not know: it exits at start, the actor crashes,
and the environment does not start. Without that guard, the agent-server would run without the key
and accept each request. The demo also requires 401 for its call without the key. A base template
registered before this change has the key in `--env`, and so has each template derived from it: each
command in their environments gets the key. The demo prints a note when it reuses such a base; run
it again with `RECREATE=1` (and `SESSION_KEY`, if other clients use the key) to delete them and
register the base with `--sidecar-env`. A command that runs as the same user can still read the key
from the agent-server's `/proc/<pid>/environ`; see the
[threat model](../../docs/security/threat-model.md#the-openhands-agent-server).

## A fleet rollout

`fleet_rollout.py` is the agent-sandbox-rl shape: `ate_env_rl.SandboxFleet` acquires a sandbox per
task, each rollout binds a workspace to its handle with `make_handle_workspace`, and the fleet
releases. Point it at a base template with the agent-server layer (`demo.sh` registers one):

```bash
SUBSTRATE_ENV_API=127.0.0.1:7777 OH_TEMPLATE=oh-agent-server OH_SESSION_KEY=<key> \
  OH_IMAGE=docker.io/library/python@sha256:<digest>,docker.io/library/debian@sha256:<digest> \
  OH_WARM=2 python examples/openhands/fleet_rollout.py
```

`OH_WARM` keeps that many idle sandboxes per image (`set_pool_replicas`); `OH_API_TOKEN` is the
ate-env-api bearer when the API runs with `-auth-token-file`. `OH_PROXY_URL` is the port proxy
base URL (default: `SUBSTRATE_ENV_API` as-is when it includes a scheme, otherwise `http://` and
`SUBSTRATE_ENV_API`), and `ATESPACE` the atespace (default `ate-env`). For a deployment with TLS, see
[TLS](#tls); the address changes when a rollout opens a `Conversation`.

## Limits

- With `API_TOKEN`, `codeact_agent.py` and `convo_with_ate_env.py` pass it to `AteEnvWorkspace` as
  `api_token`, and the event WebSocket of a `RemoteConversation` carries a port capability. An
  ate-env-api without port capability support answers that WebSocket with 401 (see the
  integration's [Limits](../../integrations/openhands/README.md#limits)).

- `codeact_agent.py` calls the model from inside the environment (see above); `run_trajectory.py`
  and a client-side agent built on it do not.
- `codeact_agent.py` sends `LLM_API_KEY` to the agent-server inside the sandbox, as part of the
  agent's model settings. The agent's commands run there as the same user, so a task, or a model
  steered by one, can read the key (from the agent-server's memory or its conversation files, which
  also end up in snapshots). Use a key scoped and rate-limited for this purpose, a model endpoint
  inside the cluster that needs no key, or `--scripted`. The script creates the conversation with
  `delete_on_close=True`, so the agent-server deletes it, files included, when the script ends; a
  client that dies first leaves it behind until the environment is deleted.
- `oh_tool.py` listens on all interfaces (port 9100), so it is reachable through ate-env-api like the
  agent-server. It requires the agent-server's session key in `X-Session-API-Key` on every request
  (401 otherwise, compared in constant time) and refuses to start without `OH_SESSION_API_KEYS_0`.
  The agent-server removes that variable from the commands it runs, so `run_trajectory.py` passes it
  in the start command; the agent-server keeps that command in its record of commands, which only
  holders of the key can read. A malformed request gets 400, a non-numeric port is an error.
  `run_trajectory.py` stops it with an authenticated `POST /shutdown` and deletes `/tmp/oh_tool.py`
  and its log at the end of the run, also after an error; if the client dies first, the server
  keeps running in the environment (and in its snapshots) until the environment is deleted or
  someone with the key posts `/shutdown`. The file editor's undo history stays under `/tmp`.
