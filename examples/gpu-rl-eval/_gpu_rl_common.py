# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Shared helpers for the GPU RL evaluation examples."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import math
import os
import re
import shlex
import sys
import tempfile
import textwrap
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from ate_env_rl import Client, Env

DEFAULT_ENDPOINT = "127.0.0.1:7777"
RPC_TIMEOUT_S = 120.0
SUSPEND_TIMEOUT_S = 300.0
MAX_TIMEOUT_S = 86400.0
_DELETE_TIMEOUT_S = 30.0
_SHELL_TIMEOUT_SLACK_S = 30.0
_TAIL_BYTES = 65536
_RUN_ID_RE = re.compile(r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")
_MAX_RUN_ID_LEN = 56
_TERMINAL_LOST_REASONS = frozenset({"crashed", "deleted", "replaced"})

# 1 Hz nvidia-smi sampler embedded into guest bash scripts.
NVSMI_HELPER = r"""
start_nvsmi() {
  rm -f /tmp/nvsmi.csv
  nvidia-smi \
    --query-gpu=utilization.gpu,utilization.memory,memory.used,memory.total,power.draw \
    --format=csv,noheader,nounits -l 1 </dev/null >/tmp/nvsmi.csv 2>/dev/null &
  NVSMI_PID=$!
}
stop_nvsmi() {
  if [ -n "${NVSMI_PID:-}" ]; then
    kill "${NVSMI_PID}" 2>/dev/null || true
    wait "${NVSMI_PID}" 2>/dev/null || true
    NVSMI_PID=""
  fi
  "$1" - <<'PY'
from pathlib import Path

p = Path("/tmp/nvsmi.csv")
if not p.exists():
    print("NVSMI_SUMMARY: no samples")
    raise SystemExit(0)
rows = []
pwr = []
for line in p.read_text(encoding="utf-8", errors="replace").splitlines():
    parts = [x.strip() for x in line.split(",")]
    if len(parts) != 5:
        continue
    try:
        rows.append([float(x) for x in parts[:4]])
    except ValueError:
        continue
    try:
        pwr.append(float(parts[4]))
    except ValueError:
        # Some virtualized GPUs report [N/A] for power.draw while utilization is valid.
        continue
if not rows:
    print("NVSMI_SUMMARY: 0 valid samples")
    raise SystemExit(0)
gpu = [r[0] for r in rows]
mem_u = [r[1] for r in rows]
vram = [r[2] for r in rows]
power_text = f"{max(pwr):.1f}W" if pwr else "N/A"
print(
    f"NVSMI_SUMMARY: samples={len(rows)} "
    f"peak_gpu_util={max(gpu):.0f}% "
    f"avg_gpu_util={sum(gpu) / len(gpu):.1f}% "
    f"peak_mem_util={max(mem_u):.0f}% "
    f"peak_vram={max(vram):.0f}/{rows[0][3]:.0f}MiB "
    f"peak_power={power_text}"
)
PY
}
trap 'kill "${NVSMI_PID:-}" 2>/dev/null || true' EXIT
"""


def add_common_args(
    parser: argparse.ArgumentParser,
    *,
    default_template: str,
    default_run_prefix: str,
) -> None:
    """Register CLI flags shared by the GPU evaluation scripts."""
    from ate_env_rl import DEFAULT_ATESPACE

    parser.add_argument(
        "--endpoint",
        default=os.environ.get("SUBSTRATE_ENV_API") or DEFAULT_ENDPOINT,
        help=(
            f"ate-env-api address (default: SUBSTRATE_ENV_API or {DEFAULT_ENDPOINT}). "
            "Auth and TLS read SUBSTRATE_ENV_AUTH_TOKEN(_FILE) and SUBSTRATE_ENV_TLS_*."
        ),
    )
    parser.add_argument(
        "--atespace",
        default=DEFAULT_ATESPACE,
        help=f"Substrate atespace (default: {DEFAULT_ATESPACE}).",
    )
    parser.add_argument(
        "--template",
        default=default_template,
        help=f"ActorTemplate name registered by register-templates.sh (default: {default_template}).",
    )
    parser.add_argument(
        "--run-id",
        default=f"{default_run_prefix}-{int(time.time())}",
        help="Lowercase RFC 1123 prefix for environment IDs created by this run.",
    )
    parser.add_argument(
        "--wake-timeout",
        type=float,
        default=900.0,
        help="Seconds to wait for the initial cold image pull and wake (default: 900).",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Optional path to write the JSON run summary.",
    )


def require_positive_finite(
    parser: argparse.ArgumentParser,
    flag: str,
    value: float,
    *,
    max_value: float = MAX_TIMEOUT_S,
) -> None:
    """Reject non-finite, non-positive, or overly large float CLI flags."""
    if not math.isfinite(value) or value <= 0 or value > max_value:
        parser.error(f"{flag} must be finite, positive, and at most {max_value:g}")


def validate_common_args(parser: argparse.ArgumentParser, args: argparse.Namespace) -> None:
    """Validate CLI flags added by add_common_args."""
    require_positive_finite(parser, "--wake-timeout", args.wake_timeout)
    if len(args.run_id) > _MAX_RUN_ID_LEN or not _RUN_ID_RE.match(args.run_id):
        parser.error(
            f"--run-id must be 1 to {_MAX_RUN_ID_LEN} lowercase RFC 1123 characters "
            "(a-z, 0-9, '-')"
        )


def parse_boot_id(stdout: str) -> str:
    """Extract the kernel boot_id emitted by the wait_ready shell probe."""
    lines = [line.strip() for line in stdout.splitlines() if line.strip()]
    if len(lines) < 2 or lines[0] != "READY":
        raise ValueError(f"unexpected readiness output: {stdout!r}")
    return lines[1]


async def delete_if_exists(
    client: Client,
    env_id: str,
    atespace: str,
    *,
    timeout: float = _DELETE_TIMEOUT_S,
) -> None:
    """Delete an environment, ignoring only NotFoundError."""
    from ate_env_rl import NotFoundError

    try:
        await asyncio.wait_for(
            client.delete(env_id, atespace=atespace, timeout=timeout),
            timeout=timeout + 5.0,
        )
    except NotFoundError:
        return


async def cleanup_env(
    client: Client,
    env_id: str,
    atespace: str,
    *,
    timeout: float = _DELETE_TIMEOUT_S,
) -> None:
    """Delete an environment in a finally block without masking an active error."""
    if sys.exc_info()[0] is None:
        await delete_if_exists(client, env_id, atespace, timeout=timeout)
        return
    try:
        await delete_if_exists(client, env_id, atespace, timeout=timeout)
    except Exception as exc:
        print(f"[cleanup] failed to delete {atespace}/{env_id}: {exc}", file=sys.stderr, flush=True)


async def read_json_file(
    env: Env,
    path: str,
    *,
    timeout: float = RPC_TIMEOUT_S,
) -> dict[str, Any]:
    """Read a JSON object from an environment, raising ValueError with path context."""
    raw = await asyncio.wait_for(env.read_file_bytes(path), timeout=timeout)
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"{env.id}: invalid JSON in {path}: {exc}") from exc
    if not isinstance(data, dict):
        raise ValueError(f"{env.id}: expected JSON object in {path}, got {type(data).__name__}")
    return data


async def wait_ready(
    env: Env,
    *,
    timeout_s: float = 900.0,
    poll_interval_s: float = 3.0,
) -> tuple[float, int, str]:
    """Wait until the guest runs a shell probe and return (elapsed_s, attempts, boot_id).

    Raises ValueError for non-finite or out-of-range bounds, and built-in
    TimeoutError if the environment does not answer within timeout_s.
    """
    if not math.isfinite(timeout_s) or timeout_s <= 0:
        raise ValueError(f"timeout_s must be finite and positive, got {timeout_s!r}")
    if not math.isfinite(poll_interval_s) or poll_interval_s < 0:
        raise ValueError(f"poll_interval_s must be finite and non-negative, got {poll_interval_s!r}")

    import grpc
    from ate_env_rl import InfrastructureError, RpcError, SandboxStartError
    from ate_env_rl.errors import START_FAILURE_CRASHED

    retryable_codes = frozenset(
        {
            grpc.StatusCode.UNAVAILABLE,
            grpc.StatusCode.DEADLINE_EXCEEDED,
            grpc.StatusCode.RESOURCE_EXHAUSTED,
            grpc.StatusCode.ABORTED,
            grpc.StatusCode.INTERNAL,
            grpc.StatusCode.UNKNOWN,
            None,
        }
    )

    t0 = time.monotonic()
    attempts = 0
    last_err = "no attempts completed before timeout"
    while True:
        remaining = timeout_s - (time.monotonic() - t0)
        if remaining <= 0:
            break
        attempts += 1
        call_timeout = min(120.0, remaining)
        res = None
        try:
            res = await asyncio.wait_for(
                env.shell("echo READY && cat /proc/sys/kernel/random/boot_id", timeout=call_timeout),
                timeout=call_timeout,
            )
        except SandboxStartError as exc:
            if exc.reason == START_FAILURE_CRASHED or not exc.retryable:
                raise
            last_err = f"{type(exc).__name__}({exc.reason}): {exc}"
        except InfrastructureError as exc:
            if not exc.retryable or getattr(exc, "reason", None) in _TERMINAL_LOST_REASONS:
                raise
            last_err = f"{type(exc).__name__}: {exc}"
        except RpcError as exc:
            if exc.code not in retryable_codes:
                raise
            last_err = f"RpcError({exc.code}): {exc}"
        except asyncio.TimeoutError:
            last_err = f"probe timed out after {call_timeout:.1f}s"

        if res is not None:
            if res.exit_code == 0:
                try:
                    boot_id = parse_boot_id(res.stdout)
                except ValueError as exc:
                    last_err = str(exc)
                else:
                    return round(time.monotonic() - t0, 3), attempts, boot_id
            else:
                last_err = f"rc={res.exit_code} out={res.stdout!r} err={res.stderr!r}"

        elapsed = time.monotonic() - t0
        if attempts in (1, 3, 6) or attempts % 10 == 0:
            print(f"  [wake] {env.id} attempt={attempts} ({elapsed:.1f}s): {last_err[:200]}", flush=True)
        remaining_after = timeout_s - elapsed
        if remaining_after <= 0:
            break
        await asyncio.sleep(min(poll_interval_s, remaining_after))

    raise TimeoutError(
        f"timed out waking {env.id} after {timeout_s}s ({attempts} attempts); last_err={last_err}"
    )


async def bash_run(
    env: Env,
    script: str,
    script_path: str,
    *,
    cwd: str = "",
    timeout: float = 600.0,
    check: bool = True,
) -> dict[str, Any]:
    """Write a bash script via FileSystemService and execute it via Env.shell.

    Env.shell runs `sh -c` (dash on Ubuntu), so writing a script with
    #!/usr/bin/env bash and running bash explicitly avoids POSIX sh differences.
    """
    if not math.isfinite(timeout) or timeout <= 0 or timeout > MAX_TIMEOUT_S:
        raise ValueError(f"timeout must be finite, positive, and at most {MAX_TIMEOUT_S:g}")
    full = "#!/usr/bin/env bash\nset -euo pipefail\n" + textwrap.dedent(script).lstrip()
    await asyncio.wait_for(
        env.write_file(script_path, full.encode("utf-8"), mode=0o755),
        timeout=RPC_TIMEOUT_S,
    )
    t0 = time.monotonic()
    res = await asyncio.wait_for(
        env.shell(f"bash {shlex.quote(script_path)}", cwd=cwd, timeout=timeout),
        timeout=timeout + _SHELL_TIMEOUT_SLACK_S,
    )
    out = {
        "rc": res.exit_code,
        "timed_out": res.timed_out,
        "stdout": res.stdout[-_TAIL_BYTES:],
        "stderr": res.stderr[-_TAIL_BYTES:],
        "elapsed_s": round(time.monotonic() - t0, 3),
    }
    if check and (out["rc"] != 0 or out["timed_out"] is True):
        raise RuntimeError(
            f"{script_path} failed (rc={out['rc']}, timed_out={out['timed_out']}, "
            f"elapsed={out['elapsed_s']}s)\n"
            f"stdout tail:\n{out['stdout'][-2000:]}\n"
            f"stderr tail:\n{out['stderr'][-2000:]}"
        )
    return out


def patch_template_snapshot_config(yaml_text: str) -> str:
    """Switch top-level snapshotConfig from MEMORY to ROOTFS without golden snapshots.

    Works with or without optional sibling keys such as storageLocation. Raises
    ValueError if preferredFidelity: SNAPSHOT_FIDELITY_MEMORY is missing or
    appears more than once, or if goldenSnapshotConfig is already set.
    """
    lines = yaml_text.splitlines(keepends=True)
    in_snapshot = False
    child_indent: int | None = None
    replaced = 0
    out: list[str] = []
    for line in lines:
        stripped = line.lstrip(" ")
        indent = len(line) - len(stripped)
        is_content = bool(stripped.strip()) and not stripped.startswith("#")
        if in_snapshot and is_content and indent == 0:
            in_snapshot = False
            child_indent = None
        if not in_snapshot and indent == 0 and stripped.rstrip("\r\n") == "snapshotConfig:":
            in_snapshot = True
            child_indent = None
            out.append(line)
            continue
        if in_snapshot and is_content:
            if child_indent is None:
                child_indent = indent
            if indent == child_indent:
                if stripped.startswith("goldenSnapshotConfig:"):
                    raise ValueError("snapshotConfig already defines goldenSnapshotConfig")
                if stripped.rstrip("\r\n") == "preferredFidelity: SNAPSHOT_FIDELITY_MEMORY":
                    pad = " " * indent
                    eol = "\r\n" if line.endswith("\r\n") else "\n"
                    out.append(f"{pad}goldenSnapshotConfig:{eol}")
                    out.append(f"{pad}  mode: GOLDEN_SNAPSHOT_MODE_DISABLED{eol}")
                    out.append(f"{pad}preferredFidelity: SNAPSHOT_FIDELITY_ROOTFS{eol}")
                    replaced += 1
                    continue
        out.append(line)
    if replaced != 1:
        raise ValueError(
            "expected 1 preferredFidelity: SNAPSHOT_FIDELITY_MEMORY entry under "
            f"snapshotConfig, found {replaced}"
        )
    return "".join(out)


GPU_SELECTOR_KEY = "rl.ate.dev/nvidia-gpu"


def add_gpu_worker_selector(yaml_text: str) -> str:
    """Add rl.ate.dev/nvidia-gpu: "true" to the top-level workerSelector.matchLabels.

    Substrate builds with GPU placement opt-in (gke-labs/substrate-rl#61) give
    a GPU worker only to actors whose worker selector names this key. Leaves
    the input unchanged when the key is already the quoted string "true" (or
    'true'). Raises ValueError when the template has no block-style
    workerSelector.matchLabels with at least one label, or when the key has
    another value, including an unquoted true, which YAML reads as a boolean
    and matchLabels (a map of strings) does not accept.
    """
    lines = yaml_text.splitlines(keepends=True)
    in_selector = False
    in_match = False
    match_indent: int | None = None
    label_indent: int | None = None
    insert_at: int | None = None
    for i, line in enumerate(lines):
        stripped = line.lstrip(" ")
        indent = len(line) - len(stripped)
        content = stripped.rstrip("\r\n")
        if not content.strip() or content.startswith("#"):
            continue
        if indent == 0:
            if in_selector:
                break
            in_selector = content == "workerSelector:"
            continue
        if not in_selector:
            continue
        if match_indent is None or indent <= match_indent:
            if in_match:
                break
            if content == "matchLabels:":
                in_match = True
                match_indent = indent
            continue
        if label_indent is None:
            label_indent = indent
        if indent != label_indent:
            continue
        key, sep, value = content.partition(":")
        if not sep:
            raise ValueError(f"unexpected matchLabels entry {content!r}")
        if key.strip().strip("\"'") == GPU_SELECTOR_KEY:
            if value.strip() not in ('"true"', "'true'"):
                raise ValueError(
                    f'{GPU_SELECTOR_KEY} must be the string "true", found {value.strip()!r}'
                )
            return yaml_text
        insert_at = i
    if insert_at is None or label_indent is None:
        raise ValueError("expected a workerSelector.matchLabels block with at least one label")
    eol = "\r\n" if lines[insert_at].endswith("\r\n") else "\n"
    if not lines[insert_at].endswith(("\n", "\r\n")):
        lines[insert_at] += eol
    lines.insert(insert_at + 1, f'{" " * label_indent}{GPU_SELECTOR_KEY}: "true"{eol}')
    return "".join(lines)


def write_results(path: Path | None, results: dict[str, Any]) -> None:
    """Write JSON results atomically when an output path was provided.

    The record goes to a temporary file in the same directory first, then
    os.replace moves it into place, so a reader never sees a partial file.
    """
    if path is None:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(json.dumps(results, indent=2) + "\n")
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise
    print(f"[results] wrote {path}", flush=True)


def main_patch_template(stdin: Any = None, stdout: Any = None, stderr: Any = None) -> int:
    """Stdlib-only entry point used by register-templates.sh.

    Switches snapshotConfig to ROOTFS and opts the template in to GPU workers.
    Prints a one-line error instead of a traceback when the input is not a
    rendered ActorTemplate (for example, when ate-env failed and wrote nothing).
    """
    stdin = stdin or sys.stdin
    stdout = stdout or sys.stdout
    stderr = stderr or sys.stderr
    try:
        patched = patch_template_snapshot_config(stdin.read())
    except ValueError as exc:
        stderr.write(f"error: cannot patch ActorTemplate snapshotConfig: {exc}\n")
        return 1
    try:
        patched = add_gpu_worker_selector(patched)
    except ValueError as exc:
        stderr.write(f"error: cannot add {GPU_SELECTOR_KEY} to the ActorTemplate workerSelector: {exc}\n")
        return 1
    stdout.write(patched)
    return 0


if __name__ == "__main__":
    sys.exit(main_patch_template())
