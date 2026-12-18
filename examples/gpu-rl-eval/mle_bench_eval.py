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

"""Two-episode MLE-bench GPU RL loop via ate_env_rl.

Runs the unmodified upstream MLE-bench environment image with ate-env-guest
mounted read-only at /ate:
  1. Episode 1 checks GPU execution across the image's bundled frameworks
     (PyTorch ResNet-18 AMP, XGBoost hist, TensorFlow Keras Conv2D), generates
     a synthetic aerial-cactus-identification dataset (no Kaggle credentials
     required), and validates and grades the sample submission.
  2. Episode 2 trains a ResNet-18 classifier on CUDA, suspends the environment
     with ROOTFS fidelity, resumes it, reloads the checkpoint on CUDA, runs
     inference, and validates and grades the submission.
"""

from __future__ import annotations

import argparse
import asyncio
import math
import textwrap
import time
from typing import Any

from _gpu_rl_common import (
    NVSMI_HELPER,
    RPC_TIMEOUT_S,
    SUSPEND_TIMEOUT_S,
    add_common_args,
    bash_run,
    cleanup_env,
    delete_if_exists,
    read_json_file,
    validate_common_args,
    wait_ready,
    write_results,
)
from ate_env_rl import Client, Env, SuspendMode

DEFAULT_TEMPLATE = "gpu-mle-bench"
WARM_WAKE_TIMEOUT_S = 300.0
COMPETITION_ID = "aerial-cactus-identification"
CHECKPOINT_PATH = "/home/resnet18_cactus.pt"

GEN_DATA_PY = (
    textwrap.dedent(
        f"""
        from pathlib import Path
        import numpy as np
        import pandas as pd
        from PIL import Image

        rng = np.random.default_rng(42)
        pub = Path("/home/data/{COMPETITION_ID}/prepared/public")
        priv = Path("/private/data/{COMPETITION_ID}/prepared/private")
        priv_pub = Path("/private/data/{COMPETITION_ID}/prepared/public")
        for directory in (pub / "train", pub / "test", priv, priv_pub):
            directory.mkdir(parents=True, exist_ok=True)

        def make_img(label: int) -> Image.Image:
            arr = rng.integers(30, 140, size=(32, 32, 3), dtype=np.uint8)
            if label == 1:
                arr[8:24, 10:22, 1] = np.clip(arr[8:24, 10:22, 1].astype(int) + 110, 0, 255).astype(np.uint8)
                arr[8:24, 10:22, 0] = np.clip(arr[8:24, 10:22, 0].astype(int) - 40, 0, 255).astype(np.uint8)
            else:
                arr[8:24, 10:22, 0] = np.clip(arr[8:24, 10:22, 0].astype(int) + 90, 0, 255).astype(np.uint8)
            return Image.fromarray(arr)

        train_rows = []
        for i in range(1024):
            lbl = i % 2
            fn = f"tr_{{i:04d}}.jpg"
            make_img(lbl).save(pub / "train" / fn)
            train_rows.append({{"id": fn, "has_cactus": lbl}})
        pd.DataFrame(train_rows).to_csv(pub / "train.csv", index=False)

        test_rows, sample_rows = [], []
        for i in range(256):
            lbl = i % 2
            fn = f"te_{{i:04d}}.jpg"
            make_img(lbl).save(pub / "test" / fn)
            test_rows.append({{"id": fn, "has_cactus": lbl}})
            sample_rows.append({{"id": fn, "has_cactus": 0.5}})
        pd.DataFrame(test_rows).to_csv(priv / "test.csv", index=False)
        pd.DataFrame(sample_rows).to_csv(pub / "sample_submission.csv", index=False)
        pd.DataFrame(sample_rows).to_csv(priv_pub / "sample_submission.csv", index=False)
        print("SYNTHETIC_CACTUS_READY train=1024 test=256")
        """
    ).strip()
    + "\n"
).encode("utf-8")

TRAIN_PY = (
    textwrap.dedent(
        f"""
        import time
        from pathlib import Path
        import numpy as np
        import pandas as pd
        from PIL import Image
        import torch
        import torch.nn as nn
        import torchvision.models as models

        assert torch.cuda.is_available(), "CUDA unavailable"
        torch.manual_seed(42)
        device = torch.device("cuda:0")
        pub = Path("/home/data/{COMPETITION_ID}/prepared/public")
        df = pd.read_csv(pub / "train.csv")
        x = np.stack([np.asarray(Image.open(pub / "train" / fn), dtype=np.float32) / 255.0 for fn in df["id"]])
        x_t = torch.from_numpy(x).permute(0, 3, 1, 2).to(device)
        y_t = torch.from_numpy(df["has_cactus"].values.astype(np.float32)).unsqueeze(1).to(device)

        model = models.resnet18(weights=None, num_classes=1)
        model.conv1 = nn.Conv2d(3, 64, kernel_size=3, stride=1, padding=1, bias=False)
        model.maxpool = nn.Identity()
        model = model.to(device)
        opt = torch.optim.AdamW(model.parameters(), lr=1e-3)
        scaler = torch.cuda.amp.GradScaler()
        loss_fn = nn.BCEWithLogitsLoss()
        t0 = time.monotonic()
        batch_size = 128
        for _ in range(6):
            perm = torch.randperm(len(x_t), device=device)
            for i in range(0, len(x_t), batch_size):
                idx = perm[i : i + batch_size]
                opt.zero_grad()
                with torch.cuda.amp.autocast():
                    loss = loss_fn(model(x_t[idx]), y_t[idx])
                scaler.scale(loss).backward()
                scaler.step(opt)
                scaler.update()
        torch.cuda.synchronize()
        torch.save(model.state_dict(), "{CHECKPOINT_PATH}")
        print(
            f"TRAIN_DONE model=resnet18 epochs=6 loss={{loss.item():.4f}} "
            f"elapsed_s={{time.monotonic() - t0:.3f}} "
            f"peak_vram_mb={{torch.cuda.max_memory_allocated() / 1e6:.1f}}"
        )
        """
    ).strip()
    + "\n"
).encode("utf-8")

INFER_PY = (
    textwrap.dedent(
        f"""
        from pathlib import Path
        import numpy as np
        import pandas as pd
        from PIL import Image
        import torch
        import torch.nn as nn
        import torchvision.models as models

        assert torch.cuda.is_available(), "CUDA unavailable after resume"
        device = torch.device("cuda:0")
        pub = Path("/home/data/{COMPETITION_ID}/prepared/public")
        df = pd.read_csv(pub / "sample_submission.csv")
        x = np.stack([np.asarray(Image.open(pub / "test" / fn), dtype=np.float32) / 255.0 for fn in df["id"]])
        x_t = torch.from_numpy(x).permute(0, 3, 1, 2).to(device)

        model = models.resnet18(weights=None, num_classes=1)
        model.conv1 = nn.Conv2d(3, 64, kernel_size=3, stride=1, padding=1, bias=False)
        model.maxpool = nn.Identity()
        model.load_state_dict(torch.load("{CHECKPOINT_PATH}", map_location=device, weights_only=True))
        model = model.to(device).eval()
        with torch.no_grad(), torch.cuda.amp.autocast():
            probs = torch.sigmoid(model(x_t)).squeeze(1).float().cpu().numpy()
        df["has_cactus"] = probs
        df.to_csv("/home/submission/submission.csv", index=False)
        print(f"INFER_DONE n={{len(probs)}} min={{probs.min():.4f}} max={{probs.max():.4f}}")
        """
    ).strip()
    + "\n"
).encode("utf-8")

FRAMEWORK_BENCH_SCRIPT = (
    NVSMI_HELPER
    + r"""
PY=/opt/conda/envs/agent/bin/python
echo "NVIDIA_SMI=$(nvidia-smi --query-gpu=name,driver_version,memory.used,memory.total --format=csv,noheader)"
echo "LD_LIBRARY_PATH=${LD_LIBRARY_PATH-<unset>}"
echo "NVIDIA_VISIBLE_DEVICES=${NVIDIA_VISIBLE_DEVICES-<unset>}"

echo "=== PyTorch ResNet-18 AMP/cuDNN ==="
start_nvsmi
"${PY}" - <<'PY'
import time
import torch
import torchvision.models as models

assert torch.cuda.is_available(), "CUDA unavailable"
print(
    f"TORCH={torch.__version__} CUDA={torch.version.cuda} "
    f"DEV={torch.cuda.get_device_name(0)} CUDNN={torch.backends.cudnn.version()}"
)
model = models.resnet18(weights=None, num_classes=10).cuda()
opt = torch.optim.AdamW(model.parameters(), lr=1e-3)
scaler = torch.cuda.amp.GradScaler()
loss_fn = torch.nn.CrossEntropyLoss()
x = torch.randn(64, 3, 224, 224, device="cuda")
y = torch.randint(0, 10, (64,), device="cuda")
for _ in range(3):
    opt.zero_grad()
    with torch.cuda.amp.autocast():
        loss = loss_fn(model(x), y)
    scaler.scale(loss).backward()
    scaler.step(opt)
    scaler.update()
torch.cuda.synchronize()
t0 = time.monotonic()
for _ in range(25):
    opt.zero_grad()
    with torch.cuda.amp.autocast():
        loss = loss_fn(model(x), y)
    scaler.scale(loss).backward()
    scaler.step(opt)
    scaler.update()
torch.cuda.synchronize()
dt = time.monotonic() - t0
print(
    f"RESNET18_OK steps=25 batch=64 elapsed_s={dt:.3f} img_per_s={25 * 64 / dt:.1f} "
    f"loss={loss.item():.4f} peak_vram_mb={torch.cuda.max_memory_allocated() / 1e6:.1f}"
)
PY
stop_nvsmi "${PY}"

echo "=== XGBoost GPU hist ==="
start_nvsmi
"${PY}" - <<'PY'
import time
import numpy as np
import xgboost as xgb

rng = np.random.default_rng(0)
x = rng.standard_normal((50000, 64), dtype=np.float32)
w = rng.standard_normal(64).astype(np.float32)
y = (x @ w + rng.standard_normal(50000).astype(np.float32) * 0.5 > 0).astype(np.int32)
t0 = time.monotonic()
clf = xgb.XGBClassifier(
    n_estimators=100, max_depth=6, tree_method="hist", device="cuda", eval_metric="logloss"
)
clf.fit(x[:40000], y[:40000])
acc = (clf.predict(x[40000:]) == y[40000:]).mean()
print(f"XGBOOST_OK ver={xgb.__version__} elapsed_s={time.monotonic() - t0:.3f} val_acc={acc:.4f}")
PY
stop_nvsmi "${PY}"

echo "=== TensorFlow Keras Conv2D ==="
start_nvsmi
TF_CPP_MIN_LOG_LEVEL=2 "${PY}" - <<'PY'
import time
import numpy as np
import tensorflow as tf

gpus = tf.config.list_physical_devices("GPU")
print(f"TF={tf.__version__} GPUS={gpus}")
if not gpus:
    raise SystemExit("TensorFlow did not detect a GPU")
for gpu in gpus:
    tf.config.experimental.set_memory_growth(gpu, True)
with tf.device("/GPU:0"):
    x = np.random.randn(2048, 32, 32, 3).astype(np.float32)
    y = (x[:, 8:24, 8:24, 1].mean(axis=(1, 2)) > 0).astype(np.float32)
    model = tf.keras.Sequential([
        tf.keras.layers.Input((32, 32, 3)),
        tf.keras.layers.Conv2D(32, 3, activation="relu", padding="same"),
        tf.keras.layers.MaxPool2D(),
        tf.keras.layers.Conv2D(64, 3, activation="relu", padding="same"),
        tf.keras.layers.GlobalAveragePooling2D(),
        tf.keras.layers.Dense(1, activation="sigmoid"),
    ])
    model.compile(optimizer="adam", loss="binary_crossentropy", metrics=["accuracy"])
    t0 = time.monotonic()
    hist = model.fit(x, y, batch_size=128, epochs=5, verbose=0)
    print(f"TF_TRAIN_OK elapsed_s={time.monotonic() - t0:.3f} final_acc={hist.history['accuracy'][-1]:.4f}")
PY
stop_nvsmi "${PY}"
"""
)

VALIDATE_AND_GRADE_SCRIPT = f"""
setsid /opt/conda/envs/mleb/bin/python /private/grading_server.py </dev/null >/tmp/grade_srv.log 2>&1 &
GSRV=$!
trap 'kill -- "-${{GSRV}}" 2>/dev/null || kill "${{GSRV}}" 2>/dev/null || true; wait "${{GSRV}}" 2>/dev/null || true' EXIT
ready=0
for _ in $(seq 1 40); do
  if curl -sf http://127.0.0.1:5000/health; then
    ready=1
    break
  fi
  sleep 0.5
done
echo ""
if [ "${{ready}}" -ne 1 ]; then
  echo "grading server did not become ready" >&2
  cat /tmp/grade_srv.log >&2 || true
  exit 1
fi
bash /home/validate_submission.sh /home/submission/submission.csv
echo ""
/opt/conda/envs/mleb/bin/python - <<'PY'
import json
from pathlib import Path
import pandas as pd
from mlebench.grade import validate_submission
from mlebench.registry import registry

reg = registry.set_data_dir(Path("/private/data"))
comp = reg.get_competition("{COMPETITION_ID}")
sub_p = Path("/home/submission/submission.csv")
is_valid, msg = validate_submission(sub_p, comp)
score = float(comp.grader(pd.read_csv(sub_p), pd.read_csv(comp.answers))) if is_valid else None
payload = {{
    "competition": comp.id,
    "valid": bool(is_valid),
    "message": msg,
    "metric": comp.grader.name,
    "score": score,
}}
Path("/home/grade.json").write_text(json.dumps(payload), encoding="utf-8")
print(json.dumps(payload))
PY
"""


async def _validate_and_grade(
    env: Env,
    *,
    prefix: str,
    script_path: str,
    timeout: float = 240.0,
) -> tuple[dict[str, Any], dict[str, Any]]:
    run = await bash_run(env, prefix + "\n" + VALIDATE_AND_GRADE_SCRIPT, script_path, cwd="/home", timeout=timeout)
    grade = await read_json_file(env, "/home/grade.json")
    if grade.get("valid") is not True:
        raise RuntimeError(f"{env.id}: submission failed validation: {grade}")
    score = grade.get("score")
    if isinstance(score, bool) or not isinstance(score, (int, float)) or not math.isfinite(score):
        raise RuntimeError(f"{env.id}: /home/grade.json has invalid score: {grade}")
    return run, grade


async def run(args: argparse.Namespace) -> dict[str, Any]:
    """Execute the two-episode MLE-bench GPU evaluation loop.

    The --output record is written even when a run fails, with an error field.
    """
    results: dict[str, Any] = {
        "started_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "atespace": args.atespace,
        "template": args.template,
        "competition": COMPETITION_ID,
        "episodes": [],
    }
    client = Client(args.endpoint)
    try:
        await _run_episodes(client, args, results)
        g1 = results["episodes"][0]["grade"]
        g2 = results["episodes"][1]["grade"]
        print(f"[mle] {g1['metric']}: baseline={g1['score']:.4f} trained={g2['score']:.4f}", flush=True)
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
    """Run both episodes, appending each started episode to results.

    Each client.create call is inside the try block whose finally deletes the
    environment by ID, so a create that times out on the client after the
    server registered the environment is still cleaned up.
    """
    # Episode 1: framework checks and baseline sample submission grade.
    ep1_id = f"{args.run_id}-ep1"
    await delete_if_exists(client, ep1_id, args.atespace)
    try:
        t_c = time.monotonic()
        env1 = await asyncio.wait_for(
            client.create(ep1_id, atespace=args.atespace, template_name=args.template),
            timeout=RPC_TIMEOUT_S,
        )
        create_s = round(time.monotonic() - t_c, 3)
        wake_s, attempts, _ = await wait_ready(env1, timeout_s=args.wake_timeout)
        print(f"[mle-ep1] create={create_s}s wake={wake_s}s (attempts={attempts})", flush=True)
        ep1: dict[str, Any] = {
            "id": ep1_id,
            "create_s": create_s,
            "wake_s": wake_s,
            "wake_attempts": attempts,
        }
        # Record the episode now so a later failure still writes its timings.
        results["episodes"].append(ep1)
        bench = await bash_run(env1, FRAMEWORK_BENCH_SCRIPT, "/home/run_stack.sh", cwd="/home", timeout=360.0)
        ep1["framework_bench"] = bench
        print(f"[mle-ep1] frameworks ({bench['elapsed_s']}s):\n{bench['stdout'].strip()}", flush=True)

        await asyncio.wait_for(env1.write_file("/home/gen_data.py", GEN_DATA_PY), timeout=RPC_TIMEOUT_S)
        base_run, base_grade = await _validate_and_grade(
            env1,
            prefix=(
                "/opt/conda/envs/agent/bin/python /home/gen_data.py\n"
                f"cp /home/data/{COMPETITION_ID}/prepared/public/sample_submission.csv "
                "/home/submission/submission.csv"
            ),
            script_path="/home/run_base.sh",
            timeout=180.0,
        )
        ep1["baseline_eval"] = base_run
        ep1["grade"] = base_grade
        print(f"[mle-ep1] baseline grade={base_grade}", flush=True)
    finally:
        await cleanup_env(client, ep1_id, args.atespace)

    # Episode 2: train ResNet-18 on CUDA, ROOTFS suspend/resume, infer, grade.
    ep2_id = f"{args.run_id}-ep2"
    await delete_if_exists(client, ep2_id, args.atespace)
    try:
        t_c = time.monotonic()
        env2 = await asyncio.wait_for(
            client.create(ep2_id, atespace=args.atespace, template_name=args.template),
            timeout=RPC_TIMEOUT_S,
        )
        create2_s = round(time.monotonic() - t_c, 3)
        wake2_s, attempts2, boot_before = await wait_ready(env2, timeout_s=WARM_WAKE_TIMEOUT_S)
        print(f"[mle-ep2] create={create2_s}s wake={wake2_s}s (attempts={attempts2})", flush=True)
        ep2: dict[str, Any] = {
            "id": ep2_id,
            "create_s": create2_s,
            "wake_s": wake2_s,
            "wake_attempts": attempts2,
            "boot_before": boot_before,
        }
        results["episodes"].append(ep2)
        await asyncio.wait_for(env2.write_file("/home/gen_data.py", GEN_DATA_PY), timeout=RPC_TIMEOUT_S)
        await asyncio.wait_for(env2.write_file("/home/train.py", TRAIN_PY), timeout=RPC_TIMEOUT_S)
        await asyncio.wait_for(env2.write_file("/home/infer.py", INFER_PY), timeout=RPC_TIMEOUT_S)

        train_run = await bash_run(
            env2,
            NVSMI_HELPER
            + f"""
test ! -f {CHECKPOINT_PATH}
nvidia-smi --query-gpu=memory.used --format=csv,noheader
/opt/conda/envs/agent/bin/python /home/gen_data.py
start_nvsmi
/opt/conda/envs/agent/bin/python /home/train.py
stop_nvsmi /opt/conda/envs/agent/bin/python
""",
            "/home/run_train.sh",
            cwd="/home",
            timeout=240.0,
        )
        ep2["train"] = train_run
        print(f"[mle-ep2] train ({train_run['elapsed_s']}s):\n{train_run['stdout'].strip()}", flush=True)

        t_s = time.monotonic()
        await asyncio.wait_for(env2.suspend(mode=SuspendMode.DURABLE), timeout=SUSPEND_TIMEOUT_S)
        ep2["suspend_s"] = round(time.monotonic() - t_s, 3)
        wake_after_s, _, boot_after = await wait_ready(env2, timeout_s=WARM_WAKE_TIMEOUT_S)
        if boot_after == boot_before:
            raise RuntimeError(f"expected boot_id to change after ROOTFS resume, stayed {boot_after}")
        ep2["wake_after_suspend_s"] = wake_after_s
        ep2["boot_after"] = boot_after

        infer_run, infer_grade = await _validate_and_grade(
            env2,
            prefix=(
                f"ls -lh {CHECKPOINT_PATH}\n"
                "/opt/conda/envs/agent/bin/python /home/infer.py"
            ),
            script_path="/home/run_infer.sh",
            timeout=240.0,
        )
        ep2["infer_and_grade"] = infer_run
        ep2["grade"] = infer_grade
        print(
            f"[mle-ep2] suspend={ep2['suspend_s']}s wake={wake_after_s}s grade={infer_grade}",
            flush=True,
        )
    finally:
        await cleanup_env(client, ep2_id, args.atespace)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    add_common_args(parser, default_template=DEFAULT_TEMPLATE, default_run_prefix="gpu-mle")
    args = parser.parse_args(argv)
    validate_common_args(parser, args)
    return args


if __name__ == "__main__":
    asyncio.run(run(parse_args()))
