# Local CI

Maintainers run the CI checks locally using `make`, in a reproducible toolchain: tool versions come
from `flake.lock`, `go.mod` (including the protobuf generators, via `tool` directives) and `uv.lock`
(every Python package, for all the Python projects: one uv workspace at the repository root), so a
given commit gets the same toolchain on every host. The runs aren't hermetic: Kind E2E pulls
`kindest/node`, Substrate images and `python:3.13-slim` by pinned digest at run time and clones
Substrate at the `go.mod` pin.

Supported hosts: CI runs on `x86_64-linux` (GitHub's `ubuntu-24.04`) with Go from `go.mod` and
Python 3.13 (the previous workflow used 3.12); the uni-agent integration runs on Python 3.12,
because upstream uni-agent doesn't support 3.13 yet. The flake also provides `aarch64-linux` and
`aarch64-darwin` devShells. CI checks that the `aarch64-darwin` (Apple Silicon macOS) devShell
builds and runs the basic tools, but runs the test suites only on Linux, so treat both as best
effort. Intel macOS isn't supported, because current nixpkgs dropped `x86_64-darwin`. The E2E suite
needs Docker on any host.

Execution is managed by `hack/ci-compat.sh`, which automatically selects [Nix](https://nixos.org)
(running impurely, inheriting your environment) and falls back to Docker (`Dockerfile.ci`) if Nix is
not installed:

```bash
# Run all local CI checks (Go and Python suites)
make ci

# Run individual suites
make ci-go
make ci-python
make ci-openhands
make ci-harbor
make ci-e2b
make ci-dafny
make ci-e2e

# Run Go and Python test suites with coverage and generate reports (see docs/chores/coverage.md)
make coverage

# Preserve the Kind cluster after ci-e2e completes
KEEP_CLUSTER=1 make ci-e2e

# Also run RS-32: lower the router's --route-timeout to 30s for the resume tests, then restore it
RS32_ROUTE_TIMEOUT=1 make ci-e2e

# Also run TG-39: enable template GC (1h idle, 20m failed idle) and wait about 26 min for cleanup
TG39_TEMPLATE_GC=1 make ci-e2e

# Fast iteration: reuse an existing cluster without re-creating or deleting it
REUSE_CLUSTER=sbx-e2e-abc123 make ci-e2e

# Verify compatibility against substrate@release-1.1 (or custom git ref / local path)
make check-substrate-head
make check-substrate-head ARGS=main
make check-substrate-head ARGS=../substrate

# Verify and update dependency pins
make check-pins
make update-pins

# Before pushing: lint GitHub Actions workflows locally (offline zizmor security audit + actionlint)
make lint-actions-locally

# Enter the interactive development shell
make dev-shell

# Enter the integrations' development shells (their Python envs, from uv.lock)
nix develop .#openhands
nix develop .#uni-agent
nix develop .#harbor
nix develop .#e2b

# Without Nix: the same locked Python packages in .venv
uv sync --all-packages --all-extras

# Override the runner (auto [default: nix -> docker], nix, docker, or host)
CI_RUNNER=docker make ci
```

## Runners and Environment

- **`auto` (default):** Runs via Nix (`nix develop -c <cmd>`) if `nix` is installed, else via Docker
  if `docker` is available.
- **`nix`:** Runs impurely using `nix develop -c` without whitelisting or clearing the environment.
  Every Python env is built by Nix from `uv.lock` ([`nix/python.nix`](../../nix/python.nix), with
  uv2nix), with this repository's projects installed editable; besides the default devShell,
  `nix develop .#openhands` (Python 3.13) and `nix develop .#uni-agent` (Python 3.12) carry the
  integrations' envs, and `ci-python` builds the base and uni-agent envs it needs
  (`nix build .#python-env-base .#python-env-uni-agent`) on first use, so other commands don't pay
  for them. After editing a `pyproject.toml`, run `uv lock` in the devShell and commit `uv.lock`
  (see [check-pins.md](../chores/check-pins.md)).
- **`docker`:** Automatically builds `sandboxenv-rl-ci:local` from a copy of the tree and runs the
  command in a container. The Nix store and the Go and other caches live in named volumes
  (`sandboxenv-rl-nix`, `sandboxenv-rl-cache`), so like on a Nix host, the first run builds the
  devShell and later runs add only what changed. `docker volume rm sandboxenv-rl-nix` reclaims the
  space. Commands that write files (`make protos`, `make update-pins`) return a `git diff` that is
  applied on the host as you, so file ownership stays yours. Note that passing `--docker-socket`
  (used only by `make ci-e2e` in the Docker runner) mounts `/var/run/docker.sock`, which grants the
  container root-equivalent access to the host; `make smoke` uses `--host-network` instead. Both
  share the host network and mount the host kubeconfig read-only (a single file; a colon-separated
  `KUBECONFIG` isn't mounted), so `REUSE_CLUSTER` works under Docker too.
- **`host`:** Executes the command directly on the host, with whatever is on `PATH`. Targets that
  only need Go and Python work without Nix or Docker: `make protos` needs Go (`GOTOOLCHAIN` fetches
  the version `go.mod` asks for) and `grpcio-tools` (`uv sync --package ate-env-rl --extra dev`, or
  `pip install -e 'clients/python[dev]'`); buf and the protoc plugins come from `go.mod` through
  `go tool`. The `ci-*`, `smoke`, `check-pins`, `update-pins`, `check-substrate-head` and
  `lint-actions-locally` commands are scripts the devShell provides, so with `host` they only work
  inside `nix develop`.

<!-- prettier-ignore -->
> [!NOTE]
> Online GitHub Actions security audits (such as ref-version-mismatch and impostor-commit)
> are covered by the organization's required GitHub Actions scan on pull requests.
> `make lint-actions-locally` runs zizmor in `--offline` mode alongside actionlint.

## Developing against a local Substrate checkout

When making cross-repository changes across
[Agent Substrate](https://github.com/agent-substrate/substrate) and Env-RL, use Go workspaces
(`go.work`) to link the checkouts:

```bash
# Initialize a Go workspace linking Env-RL and your local Substrate clone
go work init . ../substrate

# Or add Substrate to an existing workspace
go work use ../substrate
```

Both `go.work` and `go.work.sum` are gitignored and never committed, ensuring CI always builds
against the strictly pinned module version.

To revert to the pinned `go.mod` dependency:

```bash
# Remove the workspace file
rm go.work go.work.sum

# Or temporarily bypass workspace mode for a command
GOWORK=off make ci-go
```

**What uses the local checkout:** The Go module graph decides where Substrate comes from. When a
workspace is active (or a `replace` directive is present in `go.mod`), the following tools
automatically build against and run with your local Substrate checkout instead of the `go.mod` pin:

- **Go compilation and test suites (`make ci-go` / `go build ./...` / `go test ./...`):** The Go
  compiler natively loads Substrate packages from the workspace directory.
- **Substrate locator (`ensure-substrate`):** Discovers the local override from the module graph,
  prints the local directory, and skips commit hash checks (strict hash verification only applies
  when there is no override).
- **Kind E2E integration pipeline (`make ci-e2e` / `hack/ci/e2e.py`):** Relies on `ensure-substrate`
  to build `kubectl-ate` from your local Substrate tree, compile the `ateworker-gvisor` container
  image from your local source, and execute cluster setup scripts (`hack/create-kind-cluster.sh` and
  `go run ./cmd/ate-setup --kind deploy ate-system`) directly from the local Substrate directory.

Other tools do not consult the Go module graph: `check-pins` validates Nix and container digests
against repository manifests, `nix devShell` manages CLI toolchain binaries, and
`check-substrate-head` manages its own isolated target ref or temporary workspace.

<!-- prettier-ignore -->
> [!NOTE]
> **Parent-directory pitfall:** Go searches upward for `go.work` files. A `go.work` file
> placed in a parent directory (such as `~/Projects/rl-substrate/go.work`) will be discovered and
> applied to all child worktrees automatically. Run `go env GOWORK` to verify which `go.work` file
> is currently active.

For maintenance chores and troubleshooting, see
[Dependency pins and how to update them](../chores/check-pins.md),
[Bumping the Substrate dependency](../chores/check-substrate-head.md), and the
[Troubleshooting guide](../chores/troubleshooting.md).
