#!/usr/bin/env python3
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

"""Two-episode RSI-bench (tasks/improve-pdhg) GPU RL loop via ate_env_rl.

Runs the unmodified upstream RSI-bench improve-pdhg image with ate-env-guest
mounted read-only at /ate:
  1. Episode 1 runs the baseline validation script (/workspace/validation/val.sh)
     on CUDA as the unprivileged pdhg-solver user (uid 10001), optionally runs
     an nvcc + torch.utils.cpp_extension.load_inline CUDA kernel check and a
     single-actor concurrency check, then verifies ROOTFS suspend and resume.
  2. Episode 2 boots a fresh environment, edits /workspace/submission/solver.py
     through Env.read_file_bytes and Env.write_file, and scores the candidate
     with the same validation script.
"""

from __future__ import annotations

import argparse
import asyncio
import math
import time
from typing import Any

import grpc
from _gpu_rl_common import (
    MAX_TIMEOUT_S,
    NVSMI_HELPER,
    RPC_TIMEOUT_S,
    SUSPEND_TIMEOUT_S,
    add_common_args,
    bash_run,
    cleanup_env,
    delete_if_exists,
    read_json_file,
    require_positive_finite,
    validate_common_args,
    wait_ready,
    write_results,
)
from ate_env_rl import Client, Env, RpcError, SandboxStartError, SuspendMode
from ate_env_rl.errors import START_FAILURE_NO_CAPACITY

DEFAULT_TEMPLATE = "gpu-rsi-pdhg"
WARM_WAKE_TIMEOUT_S = 300.0
ROUTER_NO_CAPACITY_TEXT = "no worker has room for the actor"
MARKER_PATH = "/workspace/rl_marker.txt"
MARKER_CONTENT = "PERSIST_BEFORE_SUSPEND"

# Candidate edit as (old, new, expected_count) anchored to trailing newlines.
SOLVER_PATCHES: tuple[tuple[str, str, int], ...] = (
    ("step_sum = 0.0\n", "step_sum = cost.new_tensor(0.0)\n", 1),
    (
        "step_sum += used_step.item()\n            fraction = used_step.item() / step_sum\n",
        "step_sum = step_sum + used_step\n            fraction = used_step / step_sum\n",
        1,
    ),
    (
        "if iteration <= 10 or iteration % 50 == 0:\n",
        "if iteration <= 10 or iteration % 200 == 0:\n",
        1,
    ),
    (
        "next_checkpoint = time.monotonic() + 1\n",
        "next_checkpoint = time.monotonic() + 2\n",
        2,
    ),
)

NVCC_SCRIPT = (
    NVSMI_HELPER
    + r"""
echo "NVCC=$(nvcc --version | tail -n 1)"
echo "NVIDIA_SMI=$(nvidia-smi --query-gpu=name,driver_version,memory.used,memory.total --format=csv,noheader)"
echo "LD_LIBRARY_PATH=${LD_LIBRARY_PATH-<unset>}"
echo "NVIDIA_VISIBLE_DEVICES=${NVIDIA_VISIBLE_DEVICES-<unset>}"
start_nvsmi
python3 - <<'PY'
import time
import torch
from torch.utils.cpp_extension import load_inline

cuda_src = r'''
#include <torch/extension.h>
#include <cuda_runtime.h>

__global__ void pdhg_primal_proj_kernel(
    const double* __restrict__ x,
    const double* __restrict__ grad,
    const double* __restrict__ lo,
    const double* __restrict__ hi,
    double* __restrict__ out,
    double tau,
    int64_t n) {
  int64_t i = blockIdx.x * (int64_t)blockDim.x + threadIdx.x;
  if (i < n) {
    double v = x[i] - tau * grad[i];
    if (v < lo[i]) v = lo[i];
    if (v > hi[i]) v = hi[i];
    out[i] = v;
  }
}

torch::Tensor pdhg_primal_proj(
    torch::Tensor x, torch::Tensor grad, torch::Tensor lo, torch::Tensor hi, double tau) {
  auto out = torch::empty_like(x);
  int64_t n = x.numel();
  int threads = 256;
  int blocks = (int)((n + threads - 1) / threads);
  pdhg_primal_proj_kernel<<<blocks, threads>>>(
      x.data_ptr<double>(), grad.data_ptr<double>(),
      lo.data_ptr<double>(), hi.data_ptr<double>(),
      out.data_ptr<double>(), tau, n);
  return out;
}
'''
cpp_src = (
    "torch::Tensor pdhg_primal_proj("
    "torch::Tensor x, torch::Tensor grad, torch::Tensor lo, torch::Tensor hi, double tau);"
)
t0 = time.monotonic()
ext = load_inline(
    name="pdhg_proj_ext",
    cpp_sources=cpp_src,
    cuda_sources=cuda_src,
    functions=["pdhg_primal_proj"],
    extra_cuda_cflags=["-O3", "--use_fast_math"],
    verbose=False,
)
compile_s = time.monotonic() - t0
n = 16_000_000
x = torch.randn(n, dtype=torch.float64, device="cuda")
g = torch.randn(n, dtype=torch.float64, device="cuda")
lo = torch.full((n,), -1.5, dtype=torch.float64, device="cuda")
hi = torch.full((n,), 1.5, dtype=torch.float64, device="cuda")
for _ in range(5):
    y = ext.pdhg_primal_proj(x, g, lo, hi, 0.1)
torch.cuda.synchronize()
t1 = time.monotonic()
for _ in range(50):
    y = ext.pdhg_primal_proj(x, g, lo, hi, 0.1)
torch.cuda.synchronize()
run_s = time.monotonic() - t1
ref = torch.clamp(x - 0.1 * g, lo, hi)
max_err = (y - ref).abs().max().item()
assert max_err < 1e-12, f"unexpected max_err: {max_err}"
print(
    f"NVCC_EXT_OK compile_s={compile_s:.2f} n={n} iters=50 "
    f"run_s={run_s:.3f} max_err={max_err:.3e} "
    f"peak_vram_mb={torch.cuda.max_memory_allocated() / 1e6:.1f}"
)
PY
stop_nvsmi python3
"""
)


def patch_solver(src: str) -> str:
    """Apply the candidate RL edit to solver.py, failing on unexpected hunk counts."""
    patched = src
    for idx, (old, new, expected) in enumerate(SOLVER_PATCHES, start=1):
        count = patched.count(old)
        if count != expected:
            raise ValueError(
                f"solver.py patch hunk {idx} matched {count} times (expected {expected}): {old!r}"
            )
        patched = patched.replace(old, new, expected)
    return patched


async def _run_validation(
    env: Env,
    *,
    script_path: str,
    timeout_per_case: int,
) -> tuple[dict[str, Any], dict[str, Any]]:
    script = (
        NVSMI_HELPER
        + f"""
start_nvsmi
bash /workspace/validation/val.sh --device cuda --timeout {int(timeout_per_case)}
stop_nvsmi python3
cp /logs/verifier/reward.json /workspace/reward.json
cat /workspace/reward.json
echo ""
"""
    )
    run = await bash_run(
        env,
        script,
        script_path,
        cwd="/workspace",
        timeout=min(MAX_TIMEOUT_S, max(300.0, float(timeout_per_case) * 20.0)),
    )
    reward = await read_json_file(env, "/workspace/reward.json")
    for key in ("reward", "failed_cases", "invalid"):
        if key not in reward:
            raise RuntimeError(f"{env.id}: /workspace/reward.json missing {key!r}: {reward}")
    score = reward["reward"]
    if isinstance(score, bool) or not isinstance(score, (int, float)) or not math.isfinite(score):
        raise RuntimeError(f"{env.id}: /workspace/reward.json has invalid reward: {reward}")
    if reward["failed_cases"] != 0 or reward["invalid"] != 0:
        raise RuntimeError(f"{env.id}: validation reported failed or invalid cases: {reward}")
    return run, reward


async def _check_second_env_blocked(
    client: Client,
    *,
    probe_id: str,
    atespace: str,
    template: str,
    timeout_s: float,
) -> dict[str, Any]:
    """Check whether a second environment acquires the single-GPU worker.

    Returns ``conclusive: True`` with ``blocked: True`` only when the server
    reports no capacity (START_FAILURE_NO_CAPACITY, RESOURCE_EXHAUSTED, or the
    router's "no worker has room for the actor"). A client timeout or a
    DEADLINE_EXCEEDED status cannot tell a full pool from a slow cold pull on
    another worker, so those return ``conclusive: False`` and ``blocked: None``
    and print a warning.
    """

    def _blocked(reason: str) -> dict[str, Any]:
        return {
            "conclusive": True,
            "blocked": True,
            "elapsed_s": round(time.monotonic() - t0, 3),
            "reason": reason,
        }

    def _inconclusive(reason: str) -> dict[str, Any]:
        result = {
            "conclusive": False,
            "blocked": None,
            "elapsed_s": round(time.monotonic() - t0, 3),
            "reason": reason,
        }
        print(
            f"[rsi-ep1] WARNING: concurrency check is not conclusive ({reason}); "
            "the probe neither started nor reported no capacity",
            flush=True,
        )
        return result

    await delete_if_exists(client, probe_id, atespace)
    t0 = time.monotonic()
    try:
        probe = await asyncio.wait_for(
            client.create(probe_id, atespace=atespace, template_name=template),
            timeout=RPC_TIMEOUT_S,
        )
        t0 = time.monotonic()
        try:
            res = await asyncio.wait_for(
                probe.shell("echo UNEXPECTED_READY", timeout=timeout_s),
                timeout=timeout_s,
            )
        except SandboxStartError as exc:
            if exc.reason != START_FAILURE_NO_CAPACITY:
                raise
            return _blocked(f"SandboxStartError({exc.reason})")
        except RpcError as exc:
            if exc.code == grpc.StatusCode.RESOURCE_EXHAUSTED or (
                exc.code == grpc.StatusCode.UNAVAILABLE and ROUTER_NO_CAPACITY_TEXT in str(exc)
            ):
                return _blocked(f"RpcError({exc.code})")
            if exc.code == grpc.StatusCode.DEADLINE_EXCEEDED:
                return _inconclusive(f"RpcError({exc.code})")
            raise
        except asyncio.TimeoutError:
            return _inconclusive(f"client timeout after {timeout_s}s")
        raise RuntimeError(
            f"expected {probe_id} to block on a 1-GPU worker, "
            f"got rc={res.exit_code} stdout={res.stdout!r}"
        )
    finally:
        await cleanup_env(client, probe_id, atespace)


async def run(args: argparse.Namespace) -> dict[str, Any]:
    """Execute the two-episode RSI-bench GPU evaluation loop."""
    results: dict[str, Any] = {
        "started_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "atespace": args.atespace,
        "template": args.template,
        "timeout_per_case_s": args.timeout_per_case,
        "episodes": [],
    }
    client = Client(args.endpoint)
    try:
        await _run_episodes(client, args, results)
        r1 = results["episodes"][0]["reward"]["reward"]
        r2 = results["episodes"][1]["reward"]["reward"]
        print(f"[rsi] baseline_reward={r1:.6f} candidate_reward={r2:.6f}", flush=True)
    except BaseException as exc:
        results["error"] = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        try:
            await client.close()
        finally:
            results["finished_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            write_results(args.output, results)
    return results


async def _run_episodes(client: Client, args: argparse.Namespace, results: dict[str, Any]) -> None:
    """Run both episodes, appending each finished episode to results.

    Each client.create call is inside the try block whose finally deletes the
    environment by ID, so a create that times out on the client after the
    server registered the environment is still cleaned up.
    """
    # Episode 1: unmodified baseline, optional nvcc and concurrency probes,
    # then ROOTFS suspend/resume.
    ep1_id = f"{args.run_id}-ep1"
    await delete_if_exists(client, ep1_id, args.atespace)
    try:
        t_c = time.monotonic()
        env1 = await asyncio.wait_for(
            client.create(ep1_id, atespace=args.atespace, template_name=args.template),
            timeout=RPC_TIMEOUT_S,
        )
        create_s = round(time.monotonic() - t_c, 3)
        wake_s, attempts, boot_before = await wait_ready(env1, timeout_s=args.wake_timeout)
        print(f"[rsi-ep1] create={create_s}s wake={wake_s}s (attempts={attempts})", flush=True)
        ep1: dict[str, Any] = {
            "id": ep1_id,
            "create_s": create_s,
            "wake_s": wake_s,
            "wake_attempts": attempts,
            "boot_before": boot_before,
        }
        # Record the episode now so a later failure still writes its timings.
        results["episodes"].append(ep1)

        if args.run_nvcc:
            nv = await bash_run(env1, NVCC_SCRIPT, "/workspace/run_nvcc.sh", cwd="/workspace", timeout=300.0)
            ep1["nvcc_kernel"] = nv
            print(f"[rsi-ep1] nvcc ({nv['elapsed_s']}s):\n{nv['stdout'].strip()}", flush=True)

        await bash_run(
            env1,
            "nvidia-smi --query-gpu=name,driver_version,memory.used,memory.total --format=csv,noheader\n"
            "bash /workspace/baseline/baseline.sh\n",
            "/workspace/run_prep.sh",
            cwd="/workspace",
            timeout=120.0,
        )
        ev1, reward1 = await _run_validation(
            env1,
            script_path="/workspace/run_val.sh",
            timeout_per_case=args.timeout_per_case,
        )
        ep1["validation"] = ev1
        ep1["reward"] = reward1
        print(f"[rsi-ep1] reward={reward1['reward']:.6f} ({ev1['elapsed_s']}s)", flush=True)

        if args.check_concurrency:
            conc = await _check_second_env_blocked(
                client,
                probe_id=f"{args.run_id}-probe",
                atespace=args.atespace,
                template=args.template,
                timeout_s=args.concurrency_timeout,
            )
            ep1["concurrency_check"] = conc
            print(f"[rsi-ep1] concurrency check: {conc}", flush=True)

        await asyncio.wait_for(
            env1.write_file(MARKER_PATH, (MARKER_CONTENT + "\n").encode("utf-8")),
            timeout=RPC_TIMEOUT_S,
        )
        t_s = time.monotonic()
        await asyncio.wait_for(env1.suspend(mode=SuspendMode.DURABLE), timeout=SUSPEND_TIMEOUT_S)
        ep1["suspend_s"] = round(time.monotonic() - t_s, 3)
        wake_after_s, _, boot_after = await wait_ready(env1, timeout_s=WARM_WAKE_TIMEOUT_S)
        if boot_after == boot_before:
            raise RuntimeError(f"expected boot_id to change after ROOTFS resume, stayed {boot_after}")
        ep1["wake_after_suspend_s"] = wake_after_s
        ep1["boot_after"] = boot_after
        post = await bash_run(
            env1,
            f'marker="$(cat {MARKER_PATH})"\n'
            f'test "${{marker}}" = "{MARKER_CONTENT}"\n'
            "nvidia-smi --query-gpu=name,memory.used --format=csv,noheader\n"
            "python3 -c 'import torch; assert torch.cuda.is_available(); "
            "a = torch.randn(2048, 2048, device=\"cuda\"); torch.cuda.synchronize(); "
            "print(\"POST_CUDA_OK\", float((a @ a).sum()))'\n",
            "/workspace/run_post.sh",
            cwd="/workspace",
            timeout=120.0,
        )
        ep1["after_suspend"] = post
        print(
            f"[rsi-ep1] suspend={ep1['suspend_s']}s wake={wake_after_s}s\n{post['stdout'].strip()}",
            flush=True,
        )
    finally:
        await cleanup_env(client, ep1_id, args.atespace)

    # Episode 2: fresh sandbox, candidate patch to solver.py, re-run val.sh.
    ep2_id = f"{args.run_id}-ep2"
    await delete_if_exists(client, ep2_id, args.atespace)
    try:
        t_c = time.monotonic()
        env2 = await asyncio.wait_for(
            client.create(ep2_id, atespace=args.atespace, template_name=args.template),
            timeout=RPC_TIMEOUT_S,
        )
        create2_s = round(time.monotonic() - t_c, 3)
        wake2_s, attempts2, _ = await wait_ready(env2, timeout_s=WARM_WAKE_TIMEOUT_S)
        print(f"[rsi-ep2] create={create2_s}s wake={wake2_s}s (attempts={attempts2})", flush=True)
        ep2: dict[str, Any] = {
            "id": ep2_id,
            "create_s": create2_s,
            "wake_s": wake2_s,
            "wake_attempts": attempts2,
        }
        results["episodes"].append(ep2)
        prep = await bash_run(
            env2,
            f"test ! -f {MARKER_PATH}\n"
            "nvidia-smi --query-gpu=name,memory.used,memory.total --format=csv,noheader\n"
            "bash /workspace/baseline/baseline.sh\n",
            "/workspace/run_prep.sh",
            cwd="/workspace",
            timeout=120.0,
        )
        ep2["prep"] = prep
        raw_src = await asyncio.wait_for(
            env2.read_file_bytes("/workspace/submission/solver.py"),
            timeout=RPC_TIMEOUT_S,
        )
        patched_src = patch_solver(raw_src.decode("utf-8"))
        await asyncio.wait_for(
            env2.write_file("/workspace/submission/solver.py", patched_src.encode("utf-8")),
            timeout=RPC_TIMEOUT_S,
        )

        ev2, reward2 = await _run_validation(
            env2,
            script_path="/workspace/run_val2.sh",
            timeout_per_case=args.timeout_per_case,
        )
        ep2["validation"] = ev2
        ep2["reward"] = reward2
        print(f"[rsi-ep2] reward={reward2['reward']:.6f} ({ev2['elapsed_s']}s)", flush=True)
    finally:
        await cleanup_env(client, ep2_id, args.atespace)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    add_common_args(parser, default_template=DEFAULT_TEMPLATE, default_run_prefix="gpu-rsi")
    parser.add_argument(
        "--timeout-per-case",
        type=int,
        default=12,
        help="Seconds passed to val.sh --timeout (default: 12).",
    )
    parser.add_argument(
        "--run-nvcc",
        action="store_true",
        help="Compile and run a custom float64 CUDA kernel with nvcc and load_inline.",
    )
    parser.add_argument(
        "--check-concurrency",
        action="store_true",
        help="Verify a second environment blocks on a single-replica 1-GPU WorkerPool.",
    )
    parser.add_argument(
        "--concurrency-timeout",
        type=float,
        default=15.0,
        help="Client-side timeout in seconds for --check-concurrency (default: 15).",
    )
    args = parser.parse_args(argv)
    if args.timeout_per_case < 1 or args.timeout_per_case > int(MAX_TIMEOUT_S):
        parser.error(f"--timeout-per-case must be between 1 and {int(MAX_TIMEOUT_S)}")
    require_positive_finite(parser, "--concurrency-timeout", args.concurrency_timeout)
    validate_common_args(parser, args)
    return args


if __name__ == "__main__":
    asyncio.run(run(parse_args()))
