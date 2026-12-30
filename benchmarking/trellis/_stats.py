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

"""Trellis T5 fault-rate accounting, diagnostic profile, and paired statistical gates (TB-6..TB-9)."""

from __future__ import annotations

import math
import sys
from collections.abc import Mapping, Sequence
from decimal import Decimal
from typing import Any

from ._io import CheckResult, is_finite_number, is_strict_int, round6

WILSON_Z_95_ONE_SIDED = 1.6448536269514722
DEFAULT_INFRA_FAULT_RATE_TARGET = 0.02

T5_CLOSED_OUTCOMES = frozenset(
    {
        "valid_grade",
        "infra_fault",
        "policy_timeout",
        "cancel",
        "context_cap_skip",
    }
)

H3_REQUIRED_METRICS: tuple[str, ...] = (
    "first_cmd",
    "attach",
    "tool_calls",
    "task_total",
    "wall_clock",
)

_PAIRED_ALLOWED_TOP_KEYS = frozenset({"T4", "T6", "H3", "H4"})
_STATUS_PRECEDENCE = {
    "BLOCKED": 4,
    "FAIL": 3,
    "INCONCLUSIVE": 2,
    "PASS": 1,
    "SKIPPED": 0,
}


def _betacf(a: float, b: float, x: float) -> float:
    """Continued fraction for regularized incomplete beta I_x(a, b)."""
    maxit = 200
    eps = 3e-16
    fpmin = 1e-300
    qab = a + b
    qap = a + 1.0
    qam = a - 1.0
    c = 1.0
    d = 1.0 - qab * x / qap
    if abs(d) < fpmin:
        d = fpmin
    d = 1.0 / d
    h = d
    for m in range(1, maxit + 1):
        m2 = 2 * m
        aa = m * (b - m) * x / ((qam + m2) * (a + m2))
        d = 1.0 + aa * d
        if abs(d) < fpmin:
            d = fpmin
        c = 1.0 + aa / c
        if abs(c) < fpmin:
            c = fpmin
        d = 1.0 / d
        h *= d * c
        aa = -(a + m) * (qab + m) * x / ((a + m2) * (qap + m2))
        d = 1.0 + aa * d
        if abs(d) < fpmin:
            d = fpmin
        c = 1.0 + aa / c
        if abs(c) < fpmin:
            c = fpmin
        d = 1.0 / d
        delta = d * c
        h *= delta
        if abs(delta - 1.0) < eps:
            break
    return h


def _betai(a: float, b: float, x: float) -> float:
    if x <= 0.0:
        return 0.0
    if x >= 1.0:
        return 1.0
    bt = math.exp(
        math.lgamma(a + b)
        - math.lgamma(a)
        - math.lgamma(b)
        + a * math.log(x)
        + b * math.log(1.0 - x)
    )
    if x < (a + 1.0) / (a + b + 2.0):
        return bt * _betacf(a, b, x) / a
    return 1.0 - bt * _betacf(b, a, 1.0 - x) / b


def _student_t_cdf(t_val: float, df: int) -> float:
    x = df / (df + t_val * t_val)
    ib = _betai(df / 2.0, 0.5, x)
    return 1.0 - 0.5 * ib if t_val >= 0.0 else 0.5 * ib


def t_crit_95_one_sided(df: int) -> float:
    """Exact one-sided 95% Student-t critical value (alpha=0.05) to float64 precision."""
    if not is_strict_int(df) or df < 1:
        raise ValueError(f"df must be an int >= 1, got {df!r}")
    if df > 10**16:
        return WILSON_Z_95_ONE_SIDED
    if df > 1000:
        # 4-term Cornish-Fisher expansion avoids incomplete-beta cancellation for large df.
        z = WILSON_Z_95_ONE_SIDED
        z2 = z * z
        g1 = (z2 + 1.0) * z / 4.0
        g2 = ((5.0 * z2 + 16.0) * z2 + 3.0) * z / 96.0
        g3 = (((3.0 * z2 + 19.0) * z2 + 17.0) * z2 - 15.0) * z / 384.0
        g4 = (
            ((((79.0 * z2 + 776.0) * z2 + 1482.0) * z2 - 1920.0) * z2 - 945.0)
            * z
            / 92160.0
        )
        inv = 1.0 / float(df)
        return z + inv * (g1 + inv * (g2 + inv * (g3 + inv * g4)))
    lo, hi = 1.0, 10.0
    for _ in range(100):
        mid = 0.5 * (lo + hi)
        if _student_t_cdf(mid, df) < 0.95:
            lo = mid
        else:
            hi = mid
    return 0.5 * (lo + hi)


def wilson_upper_95(failures: int, total: int) -> float:
    """One-sided 95% Wilson score upper bound (no continuity correction)."""
    if not is_strict_int(failures) or not is_strict_int(total):
        raise ValueError("failures and total must be integers")
    if total <= 0 or failures < 0 or failures > total:
        raise ValueError(f"invalid Wilson inputs: failures={failures}, total={total}")
    z = WILSON_Z_95_ONE_SIDED
    try:
        total_f = float(total)
        p = failures / total
    except OverflowError:
        p = float(Decimal(failures) / Decimal(total))
        return min(1.0, max(0.0, p))
    z2 = z * z
    denom = 1.0 + z2 / total_f
    center = p + z2 / (2.0 * total_f)
    margin = z * math.sqrt((p * (1.0 - p) + z2 / (4.0 * total_f)) / total_f)
    return min(1.0, (center + margin) / denom)


def evaluate_organic_t5(
    scheduled_rollout_ids: set[str] | frozenset[str],
    attempts: Sequence[Mapping[str, Any]],
    *,
    max_rate: float = DEFAULT_INFRA_FAULT_RATE_TARGET,
) -> CheckResult:
    """Evaluate organic T5 infra fault rate with final-attempt dedup and 95% Wilson bound (TB-6)."""
    if not is_finite_number(max_rate) or not (0.0 < float(max_rate) <= 1.0):
        return CheckResult(
            key="TB-6:organic_t5",
            status="FAIL",
            detail=f"max_rate must be a finite number in (0, 1], got {max_rate!r}",
        )
    max_rate_f = float(max_rate)

    if not isinstance(scheduled_rollout_ids, (set, frozenset)):
        return CheckResult(
            key="TB-6:organic_t5",
            status="FAIL",
            detail="scheduled_rollout_ids must be a set or frozenset of non-blank strings",
        )
    if not scheduled_rollout_ids:
        return CheckResult(
            key="TB-6:organic_t5",
            status="FAIL",
            detail="scheduled_rollout_ids must be non-empty",
        )
    for rid in scheduled_rollout_ids:
        if not isinstance(rid, str) or not rid.strip():
            return CheckResult(
                key="TB-6:organic_t5",
                status="FAIL",
                detail=f"invalid scheduled rollout_id: {rid!r}",
            )

    if not isinstance(attempts, Sequence) or isinstance(attempts, (str, bytes)):
        return CheckResult(
            key="TB-6:organic_t5",
            status="FAIL",
            detail="attempts must be a list of attempt objects",
        )

    grouped: dict[str, list[tuple[int, str]]] = {}
    errors: list[str] = []
    for idx, att in enumerate(attempts):
        if not isinstance(att, Mapping):
            errors.append(f"attempts[{idx}]: expected object")
            continue
        rid = att.get("rollout_id")
        ridx = att.get("retry_index")
        outcome = att.get("outcome")
        if not isinstance(rid, str) or not rid.strip():
            errors.append(f"attempts[{idx}]: rollout_id must be a non-blank string")
            continue
        if not is_strict_int(ridx) or ridx < 0:
            errors.append(f"attempts[{idx}]: retry_index must be an integer >= 0")
            continue
        if not isinstance(outcome, str) or outcome not in T5_CLOSED_OUTCOMES:
            errors.append(
                f"attempts[{idx}]: outcome {outcome!r} not in {sorted(T5_CLOSED_OUTCOMES)}"
            )
            continue
        grouped.setdefault(rid, []).append((ridx, outcome))

    if errors:
        return CheckResult(
            key="TB-6:organic_t5", status="FAIL", detail="; ".join(errors[:5])
        )

    seen_ids = set(grouped.keys())
    missing = sorted(scheduled_rollout_ids - seen_ids)
    extra = sorted(seen_ids - scheduled_rollout_ids)
    if missing or extra:
        parts = []
        if missing:
            parts.append(f"missing scheduled rollout IDs: {missing[:5]}")
        if extra:
            parts.append(f"unknown extra rollout IDs: {extra[:5]}")
        return CheckResult(
            key="TB-6:organic_t5", status="FAIL", detail="; ".join(parts)
        )

    infra_faults_k = 0
    valid_grades = 0
    policy_timeouts = 0
    cancels = 0
    context_cap_skips = 0

    for rid in sorted(scheduled_rollout_ids):
        rows = sorted(grouped[rid], key=lambda item: item[0])
        indices = [r[0] for r in rows]
        expected_indices = list(range(len(rows)))
        if indices != expected_indices:
            return CheckResult(
                key="TB-6:organic_t5",
                status="FAIL",
                detail=(
                    f"rollout {rid!r} retry_index values {indices} are not contiguous "
                    f"0..{len(rows) - 1}"
                ),
            )
        final_outcome = rows[-1][1]
        if final_outcome == "infra_fault":
            infra_faults_k += 1
        elif final_outcome == "valid_grade":
            valid_grades += 1
        elif final_outcome == "policy_timeout":
            policy_timeouts += 1
        elif final_outcome == "cancel":
            cancels += 1
        elif final_outcome == "context_cap_skip":
            context_cap_skips += 1

    scheduled_n = len(scheduled_rollout_ids)
    eligible_n = scheduled_n - context_cap_skips
    metrics: dict[str, Any] = {
        "scheduled_rollouts": scheduled_n,
        "eligible_rollouts": eligible_n,
        "infra_faults_k": infra_faults_k,
        "valid_grades": valid_grades,
        "policy_timeouts": policy_timeouts,
        "cancels": cancels,
        "context_cap_skips": context_cap_skips,
    }
    if eligible_n <= 0:
        return CheckResult(
            key="TB-6:organic_t5",
            status="FAIL",
            detail="eligible_rollouts denominator is 0 after excluding context_cap_skip",
            metrics=metrics,
        )

    rate = infra_faults_k / eligible_n
    upper_95 = wilson_upper_95(infra_faults_k, eligible_n)
    metrics["t5_infra_fault_rate"] = round6(rate)
    metrics["t5_wilson_upper_95"] = round6(upper_95)

    if valid_grades == 0:
        return CheckResult(
            key="TB-6:organic_t5",
            status="FAIL",
            detail="valid_grades == 0 (unattributed timeout/fault-only run)",
            metrics=metrics,
        )
    if rate >= max_rate_f:
        return CheckResult(
            key="TB-6:organic_t5",
            status="FAIL",
            detail=f"infra fault rate {rate:.6f} ({infra_faults_k}/{eligible_n}) >= {max_rate_f}",
            metrics=metrics,
        )
    if upper_95 < max_rate_f:
        return CheckResult(
            key="TB-6:organic_t5",
            status="PASS",
            detail=(
                f"infra fault rate {rate:.6f} ({infra_faults_k}/{eligible_n}), "
                f"95% Wilson upper {upper_95:.6f} < {max_rate_f}"
            ),
            metrics=metrics,
        )
    return CheckResult(
        key="TB-6:organic_t5",
        status="INCONCLUSIVE",
        detail=(
            f"point rate {rate:.6f} < {max_rate_f} but 95% Wilson upper "
            f"{upper_95:.6f} >= {max_rate_f}"
        ),
        metrics=metrics,
    )


def evaluate_diagnostic_profile(
    diagnostic_doc: Mapping[str, Any],
    *,
    arm_runs: Mapping[str, str],
    arm_orphans: Mapping[str, int],
    arm_passing: Mapping[str, bool],
    arm_infra_fault_counts: Mapping[str, int | None] | None = None,
    arm_observed_nodes: Mapping[str, Sequence[str]] | None = None,
    arm_validity_waived: Mapping[str, bool] | None = None,
    arm_fault_classifications: Mapping[str, Mapping[str, Any] | None] | None = None,
) -> CheckResult:
    """Validate diagnostic fault-injection profile and zero-escape invariants (TB-7)."""
    if not isinstance(diagnostic_doc, Mapping):
        return CheckResult(
            key="TB-7:diagnostic_profile",
            status="FAIL",
            detail="diagnostic JSON must be an object",
        )

    failures: list[str] = []

    fault_name = diagnostic_doc.get("fault_name")
    if not isinstance(fault_name, str) or not fault_name.strip():
        failures.append("fault_name must be a non-empty string")

    target_nodes = diagnostic_doc.get("target_nodes")
    if not isinstance(target_nodes, list) or not target_nodes:
        failures.append("target_nodes must be a non-empty list of strings")
    else:
        seen_nodes: set[str] = set()
        for idx, node in enumerate(target_nodes):
            if not isinstance(node, str) or not node.strip():
                failures.append(f"target_nodes[{idx}] must be a non-blank string")
            elif node in seen_nodes:
                failures.append(f"duplicate target_nodes entry {node!r}")
            else:
                seen_nodes.add(node)

    exp_min = diagnostic_doc.get("expected_infra_faults_min")
    obs_faults = diagnostic_doc.get("observed_infra_faults")
    if not is_strict_int(exp_min) or exp_min < 1:
        failures.append("expected_infra_faults_min must be an integer >= 1")
    if not is_strict_int(obs_faults) or obs_faults < 0:
        failures.append("observed_infra_faults must be an integer >= 0")
    if is_strict_int(exp_min) and exp_min >= 1 and is_strict_int(obs_faults):
        if obs_faults < exp_min:
            failures.append(
                f"observed_infra_faults ({obs_faults}) < expected_infra_faults_min ({exp_min})"
            )

    for zero_field in (
        "leaked_reward_zero",
        "leaked_task_errors",
        "leaked_valid_updates",
        "orphan_count",
    ):
        val = diagnostic_doc.get(zero_field)
        if not is_strict_int(val) or val < 0:
            failures.append(f"{zero_field} must be a non-negative integer")
        elif val != 0:
            failures.append(f"{zero_field} must be 0, got {val}")

    # Cross-check orphan_count against report.json across all arms.
    total_report_orphans = sum(arm_orphans.values())
    if is_strict_int(diagnostic_doc.get("orphan_count")):
        if diagnostic_doc["orphan_count"] != total_report_orphans:
            failures.append(
                f"diagnostic orphan_count ({diagnostic_doc['orphan_count']}) != "
                f"report.json total orphans ({total_report_orphans})"
            )

    control_run_ids = diagnostic_doc.get("control_run_ids")
    run_to_arm = {run_id: arm for arm, run_id in arm_runs.items()}
    if not isinstance(control_run_ids, list) or not control_run_ids:
        failures.append("control_run_ids must be a non-empty list of non-blank strings")
    else:
        seen_ctrl: set[str] = set()
        for idx, cid in enumerate(control_run_ids):
            if not isinstance(cid, str) or not cid.strip():
                failures.append(f"control_run_ids[{idx}] must be a non-blank string")
                continue
            if cid in seen_ctrl:
                failures.append(f"duplicate control_run_ids entry {cid!r}")
                continue
            seen_ctrl.add(cid)
            if cid not in run_to_arm:
                failures.append(
                    f"control_run_id {cid!r} not found among staged arm runs"
                )
            else:
                ctrl_arm = run_to_arm[cid]
                if not arm_passing.get(ctrl_arm, False):
                    failures.append(f"control arm {ctrl_arm!r} ({cid}) did not pass")
                if arm_validity_waived is not None and arm_validity_waived.get(
                    ctrl_arm, False
                ):
                    failures.append(
                        f"control arm {ctrl_arm!r} ({cid}) has invalid report.validity "
                        "(Rule 4 waiver applies to fault arms only)"
                    )
                if arm_infra_fault_counts is not None:
                    ctrl_faults = arm_infra_fault_counts.get(ctrl_arm)
                    if ctrl_faults is None:
                        failures.append(
                            f"control arm {ctrl_arm!r} ({cid}) missing fault_classification "
                            "evidence (cannot assume zero infra faults)"
                        )
                    elif ctrl_faults != 0:
                        failures.append(
                            f"control arm {ctrl_arm!r} ({cid}) has {ctrl_faults} infra faults"
                        )
                if arm_fault_classifications is not None:
                    ctrl_fc = arm_fault_classifications.get(ctrl_arm)
                    if ctrl_fc is None:
                        if arm_infra_fault_counts is None:
                            failures.append(
                                f"control arm {ctrl_arm!r} ({cid}) missing fault_classification"
                            )
                    else:
                        if ctrl_fc.get("all_rollouts", 0) <= 0:
                            failures.append(
                                f"control arm {ctrl_arm!r} ({cid}) must have all_rollouts > 0, "
                                f"got {ctrl_fc.get('all_rollouts')!r}"
                            )
                        if ctrl_fc.get("infra_fault_rate", 0.0) != 0.0:
                            failures.append(
                                f"control arm {ctrl_arm!r} ({cid}) must have infra_fault_rate == 0, "
                                f"got {ctrl_fc.get('infra_fault_rate')!r}"
                            )
        # Must leave at least one distinct fault arm run outside control_run_ids.
        if seen_ctrl and seen_ctrl.issuperset(set(run_to_arm.keys())):
            failures.append(
                "control_run_ids must be distinct from fault arm run IDs "
                "(all staged arms listed as controls)"
            )
        elif seen_ctrl:
            ctrl_arms = {run_to_arm[cid] for cid in seen_ctrl if cid in run_to_arm}
            fault_arms = [a for a in sorted(arm_runs.keys()) if a not in ctrl_arms]
            if arm_observed_nodes is not None and isinstance(target_nodes, list):
                fault_nodes: set[str] = set()
                for fa in fault_arms:
                    fault_nodes.update(arm_observed_nodes.get(fa, ()))
                unknown_nodes = sorted(
                    n
                    for n in target_nodes
                    if isinstance(n, str) and n.strip() and n not in fault_nodes
                )
                if unknown_nodes:
                    failures.append(
                        f"target_nodes {unknown_nodes} not present in fault arm observed cache nodes "
                        f"{sorted(fault_nodes)}"
                    )
            if arm_infra_fault_counts is not None:
                missing_fc = [
                    fa for fa in fault_arms if arm_infra_fault_counts.get(fa) is None
                ]
                if missing_fc:
                    failures.append(
                        f"fault arm(s) {missing_fc} missing fault_classification evidence"
                    )
                else:
                    actual_faults = sum(
                        int(arm_infra_fault_counts[fa] or 0) for fa in fault_arms
                    )
                    if is_strict_int(obs_faults) and actual_faults != obs_faults:
                        failures.append(
                            f"diagnostic observed_infra_faults ({obs_faults}) != "
                            f"fault arm fault_classification infra_dropped ({actual_faults})"
                        )

    if failures:
        return CheckResult(
            key="TB-7:diagnostic_profile",
            status="FAIL",
            detail="; ".join(failures),
        )
    return CheckResult(
        key="TB-7:diagnostic_profile",
        status="PASS",
        detail=(
            f"diagnostic fault {fault_name!r} observed {obs_faults} >= {exp_min} infra faults "
            "with zero leaks/orphans and passing controls"
        ),
    )


def _align_blocks(
    candidate: Any,
    baseline: Any,
    *,
    allow_zero: bool,
) -> tuple[list[tuple[str, float, float]] | None, str | None]:
    if not isinstance(candidate, Mapping) or not isinstance(baseline, Mapping):
        return (
            None,
            "candidate and baseline must be JSON objects mapping block_id to number",
        )
    cand_keys: set[str] = set()
    for k in candidate:
        if not isinstance(k, str) or not k.strip():
            return None, f"candidate block_id must be a non-blank string, got {k!r}"
        cand_keys.add(k)
    base_keys: set[str] = set()
    for k in baseline:
        if not isinstance(k, str) or not k.strip():
            return None, f"baseline block_id must be a non-blank string, got {k!r}"
        base_keys.add(k)
    if not cand_keys or not base_keys:
        return None, "candidate and baseline must be non-empty"
    if cand_keys != base_keys:
        return (
            None,
            f"block_id mismatch: missing_in_candidate={sorted(base_keys - cand_keys)}, "
            f"extra_in_candidate={sorted(cand_keys - base_keys)}",
        )
    pairs: list[tuple[str, float, float]] = []
    for bid in sorted(cand_keys):
        cv = candidate[bid]
        bv = baseline[bid]
        if not is_finite_number(cv) or not is_finite_number(bv):
            return None, f"block {bid!r}: values must be finite non-bool numbers"
        cf = float(cv)
        bf = float(bv)
        if allow_zero:
            if cf < 0.0 or bf < 0.0:
                return None, f"block {bid!r}: values must be >= 0 (got {cf}, {bf})"
        else:
            if cf <= 0.0 or bf <= 0.0:
                return None, f"block {bid!r}: values must be > 0 (got {cf}, {bf})"
        pairs.append((bid, cf, bf))
    return pairs, None


def evaluate_paired_ratio_gate(
    gate_name: str,
    candidate: Any,
    baseline: Any,
    *,
    max_ratio: float,
    strict_less: bool = False,
    min_replicates: int = 5,
    metric_key: str | None = None,
) -> CheckResult:
    """Evaluate a paired log-ratio gate with one-sided 95% Student-t upper bound (TB-8)."""
    key = f"TB-8:{gate_name}"
    if not is_strict_int(min_replicates) or min_replicates < 2:
        return CheckResult(
            key=key,
            status="BLOCKED",
            detail=f"min_replicates must be an integer >= 2, got {min_replicates!r}",
        )
    if not is_finite_number(max_ratio) or float(max_ratio) <= 0.0:
        return CheckResult(
            key=key,
            status="BLOCKED",
            detail=f"max_ratio must be a finite number > 0, got {max_ratio!r}",
        )
    pairs, err = _align_blocks(candidate, baseline, allow_zero=False)
    if err is not None or pairs is None:
        return CheckResult(key=key, status="BLOCKED", detail=err or "invalid blocks")

    n = len(pairs)
    # Use direct c/b when normal finite positive (avoids 1-ULP log(c)-log(b) drift at exact
    # boundaries like 105/100 == 1.05), falling back to log(c) - log(b) on subnormal/overflow.
    log_ratios: list[float] = []
    direct_ratios: list[float] = []
    all_direct_ok = True
    for _, c, b in pairs:
        ratio = c / b
        if ratio >= sys.float_info.min and math.isfinite(ratio):
            log_ratios.append(math.log(ratio))
            direct_ratios.append(ratio)
        else:
            log_ratios.append(math.log(c) - math.log(b))
            all_direct_ok = False
    mean_lr = math.fsum(log_ratios) / n
    max_ratio_f = float(max_ratio)
    max_lr = math.log(max_ratio_f)
    op_str = "<" if strict_less else "<="

    if n < 2:
        try:
            geom_mean = direct_ratios[0] if all_direct_ok else math.exp(mean_lr)
        except OverflowError:
            return CheckResult(key=key, status="BLOCKED", detail="ratio overflow")
        if not math.isfinite(geom_mean):
            return CheckResult(key=key, status="BLOCKED", detail="non-finite ratio")
        point_ok = (
            (geom_mean < max_ratio_f if strict_less else geom_mean <= max_ratio_f)
            if all_direct_ok
            else (mean_lr < max_lr if strict_less else mean_lr <= max_lr)
        )
        metrics_1: dict[str, Any] = {
            "n": n,
            "ratio": round6(geom_mean),
        }
        if metric_key:
            metrics_1["metric_key"] = metric_key
        if not point_ok:
            return CheckResult(
                key=key,
                status="FAIL",
                detail=f"geom_mean ratio {geom_mean:.6f} violates {op_str} {max_ratio}",
                metrics=metrics_1,
            )
        return CheckResult(
            key=key,
            status="INCONCLUSIVE",
            detail=f"n={n} < {min_replicates} replicates (geom_mean={geom_mean:.6f})",
            metrics=metrics_1,
        )

    var_lr = math.fsum((x - mean_lr) ** 2 for x in log_ratios) / (n - 1)
    sd_lr = math.sqrt(max(0.0, var_lr))
    se_lr = sd_lr / math.sqrt(n)
    t_crit = t_crit_95_one_sided(n - 1)
    upper_lr = mean_lr + t_crit * se_lr

    is_constant_direct = all_direct_ok and len(set(direct_ratios)) == 1
    try:
        if is_constant_direct:
            geom_mean = direct_ratios[0]
            upper_ratio = direct_ratios[0]
        else:
            geom_mean = math.exp(mean_lr)
            upper_ratio = math.exp(upper_lr)
    except OverflowError:
        return CheckResult(key=key, status="BLOCKED", detail="ratio exponent overflow")

    if not math.isfinite(geom_mean) or not math.isfinite(upper_ratio):
        return CheckResult(key=key, status="BLOCKED", detail="non-finite ratio bound")

    if is_constant_direct:
        point_ok = geom_mean < max_ratio_f if strict_less else geom_mean <= max_ratio_f
        upper_ok = point_ok
    else:
        point_ok = mean_lr < max_lr if strict_less else mean_lr <= max_lr
        upper_ok = upper_lr < max_lr if strict_less else upper_lr <= max_lr

    metrics: dict[str, Any] = {
        "n": n,
        "ratio": round6(geom_mean),
        "upper_95_ratio": round6(upper_ratio),
    }
    if metric_key:
        metrics["metric_key"] = metric_key

    if not point_ok:
        return CheckResult(
            key=key,
            status="FAIL",
            detail=f"geom_mean ratio {geom_mean:.6f} violates {op_str} {max_ratio}",
            metrics=metrics,
        )
    if n < min_replicates:
        return CheckResult(
            key=key,
            status="INCONCLUSIVE",
            detail=f"n={n} < {min_replicates} replicates (geom_mean={geom_mean:.6f})",
            metrics=metrics,
        )
    if upper_ok:
        return CheckResult(
            key=key,
            status="PASS",
            detail=f"geom_mean={geom_mean:.6f}, upper_95={upper_ratio:.6f} {op_str} {max_ratio}",
            metrics=metrics,
        )
    return CheckResult(
        key=key,
        status="INCONCLUSIVE",
        detail=(
            f"geom_mean={geom_mean:.6f} satisfies {op_str} {max_ratio} but "
            f"upper_95={upper_ratio:.6f} crosses threshold"
        ),
        metrics=metrics,
    )


def evaluate_h3_suite(
    candidate_by_metric: Any,
    baseline_by_metric: Any,
    *,
    min_replicates: int = 5,
) -> tuple[CheckResult, dict[str, CheckResult]]:
    """Evaluate all 5 H3 metrics (<= 1.00) with cross-metric block_id consistency (TB-8)."""
    if not isinstance(candidate_by_metric, Mapping) or not isinstance(
        baseline_by_metric, Mapping
    ):
        res = CheckResult(
            key="TB-8:H3",
            status="BLOCKED",
            detail="H3 candidate and baseline must be objects keyed by metric name",
        )
        return res, {}

    cand_metrics = set(candidate_by_metric.keys())
    base_metrics = set(baseline_by_metric.keys())
    req = set(H3_REQUIRED_METRICS)
    if cand_metrics != req or base_metrics != req:
        res = CheckResult(
            key="TB-8:H3",
            status="BLOCKED",
            detail=(
                f"H3 requires exact metrics {list(H3_REQUIRED_METRICS)}; "
                f"got candidate={sorted(cand_metrics, key=repr)}, "
                f"baseline={sorted(base_metrics, key=repr)}"
            ),
        )
        return res, {}

    per_metric: dict[str, CheckResult] = {}
    ref_blocks: set[Any] | None = None
    cross_metric_err: str | None = None

    for metric in H3_REQUIRED_METRICS:
        cm = candidate_by_metric[metric]
        bm = baseline_by_metric[metric]
        if isinstance(cm, Mapping) and isinstance(bm, Mapping):
            cur_keys = set(cm.keys())
            if ref_blocks is None:
                ref_blocks = cur_keys
            elif cur_keys != ref_blocks:
                cross_metric_err = (
                    f"H3 metric {metric!r} block_ids {sorted(cur_keys, key=repr)} differ from "
                    f"other H3 metrics {sorted(ref_blocks, key=repr)}"
                )
        per_metric[metric] = evaluate_paired_ratio_gate(
            f"H3.{metric}",
            cm,
            bm,
            max_ratio=1.0,
            strict_less=False,
            min_replicates=min_replicates,
            metric_key=f"h3_{metric}_ratio",
        )

    if cross_metric_err is not None:
        return (
            CheckResult(key="TB-8:H3", status="BLOCKED", detail=cross_metric_err),
            per_metric,
        )

    # Precedence: BLOCKED > FAIL > INCONCLUSIVE > PASS
    worst = max(
        (r.status for r in per_metric.values()),
        key=lambda s: _STATUS_PRECEDENCE.get(s, 0),
    )
    failing_parts = [
        f"{m}={r.status}" for m, r in per_metric.items() if r.status != "PASS"
    ]
    detail = (
        "all 5 H3 metrics pass (upper_95 <= 1.00)"
        if worst == "PASS"
        else f"H3 aggregate {worst}: {', '.join(failing_parts)}"
    )
    return CheckResult(key="TB-8:H3", status=worst, detail=detail), per_metric


def evaluate_h4_disk_savings(
    candidate: Any,
    baseline: Any,
    *,
    min_replicates: int = 5,
) -> CheckResult:
    """Evaluate H4 paired GiB/node savings (baseline - candidate, lower_95 > 0) (TB-9)."""
    key = "TB-9:H4"
    if not is_strict_int(min_replicates) or min_replicates < 2:
        return CheckResult(
            key=key,
            status="BLOCKED",
            detail=f"min_replicates must be an integer >= 2, got {min_replicates!r}",
        )
    pairs, err = _align_blocks(candidate, baseline, allow_zero=True)
    if err is not None or pairs is None:
        return CheckResult(key=key, status="BLOCKED", detail=err or "invalid blocks")

    n = len(pairs)
    diffs = [b - c for _, c, b in pairs]
    mean_diff = math.fsum(d / n for d in diffs)
    if not math.isfinite(mean_diff):
        return CheckResult(
            key=key, status="BLOCKED", detail="non-finite H4 mean difference"
        )

    if n < 2:
        metrics_1 = {"n": n, "mean_saving_gib": round6(mean_diff)}
        if mean_diff <= 0.0:
            return CheckResult(
                key=key,
                status="FAIL",
                detail=f"mean disk saving {mean_diff:.6f} GiB/node <= 0",
                metrics=metrics_1,
            )
        return CheckResult(
            key=key,
            status="INCONCLUSIVE",
            detail=f"n={n} < {min_replicates} replicates (mean_saving={mean_diff:.6f} GiB/node)",
            metrics=metrics_1,
        )

    # Scale deviations by max_dev to prevent OverflowError on extreme float64 values (1e308).
    devs = [d - mean_diff for d in diffs]
    max_dev = max(abs(x) for x in devs)
    if max_dev == 0.0:
        sd_diff = 0.0
    else:
        scaled_ss = math.fsum((x / max_dev) ** 2 for x in devs)
        sd_diff = max_dev * math.sqrt(scaled_ss / (n - 1))
    se_diff = sd_diff / math.sqrt(n)
    t_crit = t_crit_95_one_sided(n - 1)
    lower_95 = mean_diff - t_crit * se_diff
    if not math.isfinite(mean_diff) or not math.isfinite(lower_95):
        return CheckResult(
            key=key, status="BLOCKED", detail="non-finite H4 difference bound"
        )

    metrics = {
        "n": n,
        "mean_saving_gib": round6(mean_diff),
        "lower_95_saving_gib": round6(lower_95),
    }
    if mean_diff <= 0.0:
        return CheckResult(
            key=key,
            status="FAIL",
            detail=f"mean disk saving {mean_diff:.6f} GiB/node <= 0",
            metrics=metrics,
        )
    if n < min_replicates:
        return CheckResult(
            key=key,
            status="INCONCLUSIVE",
            detail=f"n={n} < {min_replicates} replicates (mean_saving={mean_diff:.6f} GiB/node)",
            metrics=metrics,
        )
    if lower_95 > 0.0:
        return CheckResult(
            key=key,
            status="PASS",
            detail=f"mean_saving={mean_diff:.6f} GiB/node, lower_95={lower_95:.6f} > 0",
            metrics=metrics,
        )
    return CheckResult(
        key=key,
        status="INCONCLUSIVE",
        detail=(f"mean_saving={mean_diff:.6f} > 0 but lower_95={lower_95:.6f} <= 0"),
        metrics=metrics,
    )


def evaluate_paired_file(
    paired_doc: Any,
    *,
    min_replicates: int = 5,
) -> tuple[list[CheckResult], dict[str, Any]]:
    """Evaluate --paired-json (optional T4, T6, H3, H4); rejects unknown keys/overrides."""
    if not isinstance(paired_doc, Mapping):
        return (
            [
                CheckResult(
                    key="TB-8:paired",
                    status="BLOCKED",
                    detail="paired JSON must be an object",
                )
            ],
            {},
        )

    unknown = sorted(set(paired_doc.keys()) - _PAIRED_ALLOWED_TOP_KEYS, key=repr)
    if unknown:
        return (
            [
                CheckResult(
                    key="TB-8:paired",
                    status="BLOCKED",
                    detail=f"unknown or disallowed paired gate keys/overrides: {unknown}",
                )
            ],
            {},
        )

    checks: list[CheckResult] = []
    ssot_metrics: dict[str, Any] = {}

    for gate_name, max_ratio, strict_less, ssot_key in (
        ("T4", 1.0, False, "t4_ratio"),
        ("T6", 1.05, True, "t6_ratio"),
    ):
        if gate_name not in paired_doc:
            checks.append(
                CheckResult(
                    key=f"TB-8:{gate_name}",
                    status="SKIPPED",
                    detail=f"{gate_name} omitted from paired JSON",
                )
            )
            continue
        section = paired_doc[gate_name]
        if not isinstance(section, Mapping):
            checks.append(
                CheckResult(
                    key=f"TB-8:{gate_name}",
                    status="BLOCKED",
                    detail=f"{gate_name} must be an object with candidate and baseline",
                )
            )
            continue
        extra = sorted(set(section.keys()) - {"candidate", "baseline"}, key=repr)
        if extra:
            checks.append(
                CheckResult(
                    key=f"TB-8:{gate_name}",
                    status="BLOCKED",
                    detail=f"{gate_name} disallows custom overrides/keys: {extra}",
                )
            )
            continue
        res = evaluate_paired_ratio_gate(
            gate_name,
            section.get("candidate"),
            section.get("baseline"),
            max_ratio=max_ratio,
            strict_less=strict_less,
            min_replicates=min_replicates,
            metric_key=ssot_key,
        )
        checks.append(res)
        if "ratio" in res.metrics:
            ssot_metrics[ssot_key] = res.metrics["ratio"]
        if "upper_95_ratio" in res.metrics:
            ssot_metrics[f"{ssot_key}_upper_95"] = res.metrics["upper_95_ratio"]

    if "H3" not in paired_doc:
        checks.append(
            CheckResult(
                key="TB-8:H3",
                status="SKIPPED",
                detail="H3 omitted from paired JSON",
            )
        )
    else:
        h3_sec = paired_doc["H3"]
        if not isinstance(h3_sec, Mapping):
            checks.append(
                CheckResult(
                    key="TB-8:H3",
                    status="BLOCKED",
                    detail="H3 must be an object with candidate and baseline",
                )
            )
        else:
            extra = sorted(set(h3_sec.keys()) - {"candidate", "baseline"}, key=repr)
            if extra:
                checks.append(
                    CheckResult(
                        key="TB-8:H3",
                        status="BLOCKED",
                        detail=f"H3 disallows custom overrides/keys: {extra}",
                    )
                )
            else:
                agg, per_metric = evaluate_h3_suite(
                    h3_sec.get("candidate"),
                    h3_sec.get("baseline"),
                    min_replicates=min_replicates,
                )
                checks.append(agg)
                for mname in H3_REQUIRED_METRICS:
                    if mname in per_metric:
                        mres = per_metric[mname]
                        checks.append(mres)
                        if "ratio" in mres.metrics:
                            ssot_metrics[f"h3_{mname}_ratio"] = mres.metrics["ratio"]
                        if "upper_95_ratio" in mres.metrics:
                            ssot_metrics[f"h3_{mname}_ratio_upper_95"] = mres.metrics[
                                "upper_95_ratio"
                            ]

    if "H4" not in paired_doc:
        checks.append(
            CheckResult(
                key="TB-9:H4",
                status="SKIPPED",
                detail="H4 omitted from paired JSON",
            )
        )
    else:
        h4_sec = paired_doc["H4"]
        if not isinstance(h4_sec, Mapping):
            checks.append(
                CheckResult(
                    key="TB-9:H4",
                    status="BLOCKED",
                    detail="H4 must be an object with candidate and baseline",
                )
            )
        else:
            extra = sorted(set(h4_sec.keys()) - {"candidate", "baseline"}, key=repr)
            if extra:
                checks.append(
                    CheckResult(
                        key="TB-9:H4",
                        status="BLOCKED",
                        detail=f"H4 disallows custom overrides/keys: {extra}",
                    )
                )
            else:
                h4_res = evaluate_h4_disk_savings(
                    h4_sec.get("candidate"),
                    h4_sec.get("baseline"),
                    min_replicates=min_replicates,
                )
                checks.append(h4_res)
                if "mean_saving_gib" in h4_res.metrics:
                    ssot_metrics["h4_disk_savings_gib_per_node"] = h4_res.metrics[
                        "mean_saving_gib"
                    ]
                if "lower_95_saving_gib" in h4_res.metrics:
                    ssot_metrics["h4_disk_savings_gib_per_node_lower_95"] = (
                        h4_res.metrics["lower_95_saving_gib"]
                    )

    return checks, ssot_metrics
