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

"""Prometheus histograms for the ate_env_rl client, behind the ``metrics`` extra.

``prometheus_client`` is imported and the ``ate_env_client_*`` collectors are
registered lazily: nothing touches the default registry at import. Client
timings are recorded once :func:`enable_client_metrics` has been called (a
metrics-enabled ``ate_env_rl.observability.Observer`` calls it); each histogram
registers on its first observation.
"""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import json
import logging
import math
import os
import secrets
import sys
import threading
import time
import weakref
from collections.abc import Iterator, Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from ..errors import NotFoundError
from ..faults import classify_fault, validate_fault_phase
from .trace_recorder import get_bench_context, is_measure_mode

logger = logging.getLogger("ate_env_rl.telemetry.metrics")

# One bucket set, in seconds, for every ate_env histogram.
SEC_BUCKETS = (0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 120, 300, 600)

_MISSING_EXTRA_MSG = (
    "prometheus_client not installed; metrics disabled. "
    "Install the metrics extra: pip install 'ate-env-rl[metrics]'"
)

_LOCK = threading.Lock()
_COLLECTOR_LOCK = threading.RLock()
_PROM: Any = None  # the prometheus_client module once imported, or False
_MISSING_LOGGED = False


def _load_prom() -> Any:
    """Import prometheus_client on first use; returns the module or None."""
    global _PROM  # noqa: PLW0603
    if _PROM is None:
        with _LOCK:
            if _PROM is None:
                try:
                    import prometheus_client  # pylint: disable=import-outside-toplevel
                except ImportError:
                    _PROM = False
                else:
                    _PROM = prometheus_client
    return _PROM or None


def prometheus_available() -> bool:
    """Return True when prometheus_client is importable."""
    return _load_prom() is not None


def log_missing_extra() -> None:
    """Log the missing-extra warning once per process."""
    global _MISSING_LOGGED  # noqa: PLW0603
    with _LOCK:
        if _MISSING_LOGGED:
            return
        _MISSING_LOGGED = True
    logger.warning(_MISSING_EXTRA_MSG)


def status_of(exc: BaseException) -> str:
    """The ``status`` label for a block that raised ``exc``.

    ``cancelled`` for a cancellation (``asyncio.CancelledError``, for example a
    trainer that cancels stragglers) or an interrupt (``KeyboardInterrupt``),
    so these do not count as errors; ``error`` otherwise.
    """
    if isinstance(exc, (asyncio.CancelledError, KeyboardInterrupt)):
        return "cancelled"
    return "error"


# name -> (collector, type, label names), one map per registry. The global
# registry uses _COLLECTORS; a custom registry gets its own map, held weakly so
# that it goes away with the registry. Keying by id(registry) is not safe: a
# new registry can reuse a dead one's id and would get the dead one's collector.
_Entry = tuple[Any, type, tuple[str, ...]]
_COLLECTORS: dict[str, _Entry] = {}
_REGISTRY_COLLECTORS: weakref.WeakKeyDictionary[Any, dict[str, _Entry]] = (
    weakref.WeakKeyDictionary())


def _metric(
    cls: Any,
    name: str,
    documentation: str,
    labelnames: Any = (),
    *,
    registry: Any = None,
    **kwargs: Any,
) -> Any:
    """Create a collector, or reuse the one this module created under ``name``.

    Idempotent across a second caller. A reuse must ask for the same type and
    label names, else ValueError. ``registry`` is a
    ``prometheus_client.CollectorRegistry`` (default: the global registry).
    After a module reload the cache is empty; the collector the earlier
    module registered is then looked up in the registry and checked the same
    way.
    """
    labels = tuple(labelnames)
    with _COLLECTOR_LOCK:
        cache = (_COLLECTORS if registry is None
                 else _REGISTRY_COLLECTORS.setdefault(registry, {}))
        hit = cache.get(name)
        if hit is None:
            reg_kw = {} if registry is None else {"registry": registry}
            try:
                collector = cls(name, documentation, labels, **reg_kw, **kwargs)
            except ValueError:
                collector = _registered(name, registry)
                if collector is None:
                    raise
            hit = cache[name] = (
                collector,
                type(collector),
                tuple(getattr(collector, "_labelnames", labels)),
            )
    collector, kind, have = hit
    if not issubclass(kind, cls) or have != labels:
        raise ValueError(
            f"metric {name!r} already exists as {kind.__name__}{list(have)}, "
            f"not {cls.__name__}{list(labels)}"
        )
    return collector


def _registered(name: str, registry: Any) -> Any:
    """The collector already registered under ``name`` (module reload), or None."""
    prom = _load_prom()
    reg = registry if registry is not None else (prom.REGISTRY if prom else None)
    # _names_to_collectors is a private prometheus_client attribute (there is no
    # public lookup by name). It is read only on this reload path.
    names = getattr(reg, "_names_to_collectors", {})
    for cand in (name, name + "_total", name + "_created"):
        if cand in names:
            return names[cand]
    return None


# op -> (family, help)
CLIENT_FAMILIES: dict[str, tuple[str, str]] = {
    "acquire": (
        "ate_env_client_acquire_seconds",
        "Time for the client to acquire an environment (claim or create)",
    ),
    "exec": ("ate_env_client_exec_seconds", "Time to run a command in an environment"),
    "suspend": ("ate_env_client_suspend_seconds", "Time to suspend an environment"),
    "warm_claim": (
        "ate_env_client_warm_claim_seconds",
        "Time to validate a warm claim",
    ),
    "release": (
        "ate_env_client_release_seconds",
        "Time to release (delete or recycle) an environment",
    ),
}

# Sub-phase attribution histograms separating client-side slot queuing, wire
# claim/creation RPCs, and ready-to-first-command idle latency.
SUBPHASE_FAMILIES: dict[str, tuple[str, str]] = {
    "slot_wait": (
        "ate_env_client_slot_wait_seconds",
        "Time waiting for a concurrency slot before acquiring an environment",
    ),
    "wire_claim": (
        "ate_env_client_wire_claim_seconds",
        "Time on the wire to claim or create an environment during acquire",
    ),
    "ready_to_first_command": (
        "ate_env_client_ready_to_first_command_seconds",
        "Time from environment acquire ready until the first command begins",
    ),
    "ttfi": (
        "ate_env_client_ttfi_seconds",
        "Time from the ask for a sandbox (before any slot wait) until the first command is issued",
    ),
    "grade": (
        "ate_env_client_grade_seconds",
        "Time to execute a grading command in an environment",
    ),
    "read_file": (
        "ate_env_client_read_file_seconds",
        "Time to read a file from an environment",
    ),
    "write_file": (
        "ate_env_client_write_file_seconds",
        "Time to write a file into an environment",
    ),
}

_ALLOWED_SOURCES = frozenset({"warm_pool", "cold_create", "mock", "direct"})

# Closed operation label set for ate_env_client_faults_total (AC-25.2):
# 1:1 with the 14 ate_env_client.<op> span suffixes for classified operations.
CLIENT_FAULT_OPERATIONS: frozenset[str] = frozenset(
    {
        "acquire",
        "create_environment",
        "get_environment",
        "suspend_environment",
        "set_environment_time_to_live",
        "fork_environment",
        "set_environment_egress_policy",
        "get_environment_egress_policy",
        "check_environment_egress",
        "exec",
        "read_file",
        "write_file",
        "shell",
        "start_process",
    }
)

_ACTIVE_FAULT_OPS: contextvars.ContextVar[frozenset[str]] = contextvars.ContextVar(
    "ate_env_active_fault_ops", default=frozenset()
)
_FAULT_PHASE: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "ate_env_fault_phase", default=None
)
_SUPPRESS_CLIENT_FAULTS: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "ate_env_suppress_client_faults", default=False
)
_SUPPRESS_NOT_FOUND_FAULTS: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "ate_env_suppress_not_found_faults", default=False
)

_ENABLED = False
_HISTOGRAMS: dict[str, Any] = {}
_SUBPHASE_HISTOGRAMS: dict[str, Any] = {}
_CLIENT_FAULTS: Any = None
# (family name) -> (max gauge, min gauge); see _observe_extremes.
_EXTREMES: dict[str, tuple[Any, Any]] = {}
_EXTREME_VALUES: dict[tuple[str, tuple[tuple[str, str], ...]], tuple[float, float]] = {}

_SUMMARY_LOCK = threading.Lock()
_RECORDED_OPS: dict[str, dict[str, Any]] = {}
_RECORDED_SUBPHASES: dict[tuple[str, str], dict[str, Any]] = {}
_RECORDED_OP_SKETCHES: dict[str, DDSketch] = {}
_RECORDED_SUBPHASE_SKETCHES: dict[tuple[str, str], DDSketch] = {}

DEFAULT_SKETCH_ALPHA = 0.01
DEFAULT_SKETCH_MIN_VALUE = 1e-9
METRICS_SUMMARY_SCHEMA_VERSION = "v1"
_MAX_LOG_FLOAT = math.log(sys.float_info.max)


def _validate_worker_id(worker_id: str) -> str:
    """Validate worker_id against whitespace-only values, path separators, and traversal (SL-22)."""
    if (
        not worker_id
        or not worker_id.strip()
        or worker_id in (".", "..")
        or ".." in worker_id
        or "/" in worker_id
        or "\\" in worker_id
        or "\x00" in worker_id
        or (os.sep and os.sep in worker_id)
        or (os.altsep and os.altsep in worker_id)
    ):
        raise ValueError(
            f"invalid worker_id {worker_id!r}: must be non-empty and must not contain path separators or '..'"
        )
    return worker_id


class DDSketch:
    """Mergeable logarithmic-bucket sketch with relative error bound ``alpha``.

    Any positive observation ``v > min_value`` maps to integer bin
    ``ceil(log_gamma(v))`` where ``gamma = (1 + alpha) / (1 - alpha)``.
    Observations ``<= min_value`` (including 0) are counted in ``zero_count``.
    Two sketches with matching ``alpha`` and ``min_value`` merge by bin-wise
    count addition, yielding approximate quantiles within relative error
    ``alpha`` across worker processes with bin count bounded per latency range
    and without extra Prometheus series.
    """

    __slots__ = ("alpha", "min_value", "_gamma", "_log_gamma", "_log_scale", "zero_count", "bins")

    def __init__(
        self,
        alpha: float = DEFAULT_SKETCH_ALPHA,
        min_value: float = DEFAULT_SKETCH_MIN_VALUE,
    ) -> None:
        alpha_f = float(alpha)
        min_f = float(min_value)
        if not (math.isfinite(alpha_f) and 0.0 < alpha_f < 1.0):
            raise ValueError(f"alpha must be finite and in (0, 1), got {alpha}")
        if not (math.isfinite(min_f) and min_f > 0.0):
            raise ValueError(f"min_value must be finite and > 0, got {min_value}")
        gamma = (1.0 + alpha_f) / (1.0 - alpha_f)
        if not math.isfinite(gamma):
            raise ValueError(f"alpha produces non-finite gamma: {alpha}")
        log_gamma = math.log(gamma)
        if not (math.isfinite(log_gamma) and log_gamma > 0.0):
            raise ValueError(f"alpha too small to form distinct buckets: {alpha}")
        self.alpha = alpha_f
        self.min_value = min_f
        self._gamma = gamma
        self._log_gamma = log_gamma
        self._log_scale = math.log(2.0 / (gamma + 1.0))
        self.zero_count: int = 0
        self.bins: dict[int, int] = {}

    @property
    def count(self) -> int:
        return self.zero_count + sum(self.bins.values())

    def _index(self, value: float) -> int:
        return math.ceil(math.log(value) / self._log_gamma)

    def _bin_value(self, idx: int) -> float:
        max_idx = int(math.ceil((_MAX_LOG_FLOAT - self._log_scale) / self._log_gamma))
        if idx >= max_idx:
            return sys.float_info.max
        min_idx = int(math.floor((-745.0 - self._log_scale) / self._log_gamma))
        if idx <= min_idx:
            return 0.0
        log_val = idx * self._log_gamma + self._log_scale
        if log_val >= _MAX_LOG_FLOAT:
            return sys.float_info.max
        if log_val < -745.0:
            return 0.0
        try:
            v = math.exp(log_val)
        except OverflowError:
            return sys.float_info.max
        return sys.float_info.max if math.isinf(v) else v

    def add(self, value: float, weight: int = 1) -> None:
        if weight <= 0 or not math.isfinite(value):
            return
        v = max(0.0, float(value))
        if v <= self.min_value:
            self.zero_count += weight
            return
        idx = self._index(v)
        self.bins[idx] = self.bins.get(idx, 0) + weight

    def _same_params(self, other: DDSketch) -> bool:
        return math.isclose(self.alpha, other.alpha, rel_tol=1e-12, abs_tol=0.0) and math.isclose(
            self.min_value, other.min_value, rel_tol=1e-12, abs_tol=0.0
        )

    def merge(self, other: DDSketch) -> None:
        if not self._same_params(other):
            raise ValueError(
                "cannot merge DDSketches with different parameters: "
                f"(alpha={self.alpha}, min_value={self.min_value}) vs "
                f"(alpha={other.alpha}, min_value={other.min_value})"
            )
        self.zero_count += other.zero_count
        for idx, cnt in other.bins.items():
            if cnt > 0:
                self.bins[idx] = self.bins.get(idx, 0) + cnt

    def _quantile_from_sorted(
        self,
        q: float,
        sorted_bins: Sequence[tuple[int, int]],
        total: int,
        *,
        min_val: float | None = None,
        max_val: float | None = None,
    ) -> float | None:
        if total <= 0 or math.isnan(q):
            return None
        qf = min(1.0, max(0.0, float(q)))
        if qf <= 0.0:
            est = 0.0 if self.zero_count > 0 or not sorted_bins else self._bin_value(sorted_bins[0][0])
        elif qf >= 1.0:
            est = self._bin_value(sorted_bins[-1][0]) if sorted_bins else 0.0
        else:
            rank = qf * (total - 1)
            if rank < self.zero_count or not sorted_bins:
                est = 0.0
            else:
                acc = self.zero_count
                est = self._bin_value(sorted_bins[-1][0])
                for idx, cnt in sorted_bins:
                    acc += cnt
                    if acc > rank:
                        est = self._bin_value(idx)
                        break
        if min_val is not None:
            est = max(est, float(min_val))
        if max_val is not None:
            est = min(est, float(max_val))
        return est

    def quantile(
        self,
        q: float,
        *,
        min_val: float | None = None,
        max_val: float | None = None,
    ) -> float | None:
        if math.isnan(q):
            return None
        sorted_bins = sorted((idx, cnt) for idx, cnt in self.bins.items() if cnt > 0)
        total = self.zero_count + sum(cnt for _, cnt in sorted_bins)
        return self._quantile_from_sorted(q, sorted_bins, total, min_val=min_val, max_val=max_val)

    def copy(self) -> DDSketch:
        clone = DDSketch(alpha=self.alpha, min_value=self.min_value)
        clone.zero_count = self.zero_count
        clone.bins = dict(self.bins)
        return clone

    def to_dict(self) -> dict[str, Any]:
        return {
            "alpha": self.alpha,
            "min_value": self.min_value,
            "zero_count": self.zero_count,
            "bins": {str(idx): cnt for idx, cnt in sorted(self.bins.items()) if cnt > 0},
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> DDSketch:
        raw_alpha = data.get("alpha", DEFAULT_SKETCH_ALPHA)
        raw_min = data.get("min_value", DEFAULT_SKETCH_MIN_VALUE)
        alpha = _strict_finite_nonneg_float(raw_alpha, "alpha")
        min_value = _strict_finite_nonneg_float(raw_min, "min_value")
        sketch = cls(alpha=alpha, min_value=min_value)
        zero_count = _strict_nonneg_int(data.get("zero_count", 0), "zero_count")
        sketch.zero_count = zero_count
        raw_bins = data.get("bins")
        if raw_bins is not None:
            if not isinstance(raw_bins, Mapping):
                raise ValueError("bins must be a mapping")
            for k, v in raw_bins.items():
                idx = _strict_int(k, "bin_key")
                cnt = _strict_nonneg_int(v, f"bin[{idx}]")
                if cnt > 0:
                    sketch.bins[idx] = sketch.bins.get(idx, 0) + cnt
        return sketch


def _strict_nonneg_int(val: Any, name: str) -> int:
    if isinstance(val, bool) or not isinstance(val, int):
        raise ValueError(f"{name} must be an integer >= 0, got {val!r}")
    if val < 0:
        raise ValueError(f"{name} must be >= 0, got {val}")
    return val


def _strict_int(val: Any, name: str) -> int:
    if isinstance(val, bool):
        raise ValueError(f"{name} must be an integer, got {val!r}")
    if isinstance(val, int):
        return val
    if isinstance(val, str):
        s = val.strip()
        if s and s.isascii() and (s.isdigit() or (len(s) > 1 and s[0] in "+-" and s[1:].isdigit())):
            return int(s)
    raise ValueError(f"{name} must be an integer, got {val!r}")


def _strict_finite_nonneg_float(val: Any, name: str) -> float:
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        raise ValueError(f"{name} must be a finite float >= 0, got {val!r}")
    try:
        f = float(val)
    except OverflowError as exc:
        raise ValueError(f"{name} overflows float: {val!r}") from exc
    if not math.isfinite(f) or f < 0.0:
        raise ValueError(f"{name} must be a finite float >= 0, got {val!r}")
    return f


def _attach_sketch_fields(entry: dict[str, Any], sketch: DDSketch | None) -> dict[str, Any]:
    out = dict(entry)
    if sketch is None:
        return out
    sorted_bins = sorted((idx, cnt) for idx, cnt in sketch.bins.items() if cnt > 0)
    total = sketch.zero_count + sum(cnt for _, cnt in sorted_bins)
    if total <= 0 or total != int(out.get("count", 0)):
        return out
    min_s = out.get("min_s")
    max_s = out.get("max_s")
    out["p50_s"] = sketch._quantile_from_sorted(0.50, sorted_bins, total, min_val=min_s, max_val=max_s)
    out["p90_s"] = sketch._quantile_from_sorted(0.90, sorted_bins, total, min_val=min_s, max_val=max_s)
    out["p95_s"] = sketch._quantile_from_sorted(0.95, sorted_bins, total, min_val=min_s, max_val=max_s)
    out["p99_s"] = sketch._quantile_from_sorted(0.99, sorted_bins, total, min_val=min_s, max_val=max_s)
    out["sketch"] = {
        "alpha": sketch.alpha,
        "min_value": sketch.min_value,
        "zero_count": sketch.zero_count,
        "bins": {str(idx): cnt for idx, cnt in sorted_bins},
    }
    return out


def enable_client_metrics() -> bool:
    """Start recording ``ate_env_client_*`` timings in this process.

    The switch is process-global and one-way: there is no way to turn it off,
    so a later fleet with ``enable_metrics=False`` still records them.
    Returns False (after one warning) when prometheus_client is not installed.
    """
    global _ENABLED  # noqa: PLW0603
    if _load_prom() is None:
        log_missing_extra()
        return False
    _ENABLED = True
    return True


def client_metrics_enabled() -> bool:
    """Return True when Prometheus client metrics are enabled."""
    return _ENABLED


def _histogram(op: str) -> Any:
    hist = _HISTOGRAMS.get(op)
    if hist is None:
        # Before _LOCK: _load_prom takes _LOCK itself on the first import.
        prom = _load_prom()
        with _LOCK:
            hist = _HISTOGRAMS.get(op)
            if hist is None:
                name, doc = CLIENT_FAMILIES[op]
                hist = _metric(prom.Histogram, name, doc, ["status"], buckets=SEC_BUCKETS)
                _HISTOGRAMS[op] = hist
    return hist


def _subphase_histogram(phase: str) -> Any:
    hist = _SUBPHASE_HISTOGRAMS.get(phase)
    if hist is None:
        prom = _load_prom()  # before _LOCK, as in _histogram
        with _LOCK:
            hist = _SUBPHASE_HISTOGRAMS.get(phase)
            if hist is None:
                name, doc = SUBPHASE_FAMILIES[phase]
                hist = _metric(
                    prom.Histogram,
                    name,
                    doc,
                    ["status", "source"],
                    buckets=SEC_BUCKETS,
                )
                _SUBPHASE_HISTOGRAMS[phase] = hist
    return hist


def _client_faults_counter() -> Any:
    global _CLIENT_FAULTS  # noqa: PLW0603
    counter = _CLIENT_FAULTS
    if counter is None:
        prom = _load_prom()  # before _LOCK, as in _histogram
        if prom is None:
            return None
        with _LOCK:
            counter = _CLIENT_FAULTS
            if counter is None:
                counter = _metric(
                    prom.Counter,
                    "ate_env_client_faults_total",
                    "Client and handle operations that failed, by operation, fault tier and category",
                    ["operation", "tier", "category"],
                )
                _CLIENT_FAULTS = counter
    return counter


def is_fault_operation_active(operation: str) -> bool:
    """Return True when an outer call already tracks fault counting for ``operation``."""
    return operation in _ACTIVE_FAULT_OPS.get()


@contextlib.contextmanager
def fault_phase_scope(phase: str) -> Iterator[None]:
    """Bind the active fault classification ``phase`` for nested client/handle calls (AC-26.1)."""
    validate_fault_phase(phase)
    token = _FAULT_PHASE.set(phase)
    try:
        yield
    finally:
        _FAULT_PHASE.reset(token)


def current_fault_phase(default: str) -> str:
    """Return the enclosing fault phase if active, otherwise ``default``."""
    return _FAULT_PHASE.get() or default


@contextlib.contextmanager
def track_fault_operation(operation: str) -> Iterator[bool]:
    """Track an active client fault ``operation`` to prevent same-op double-counting.

    Yields ``True`` on the outermost entry for ``operation`` in the current
    context and ``False`` when already nested inside the same ``operation``.
    """
    active = _ACTIVE_FAULT_OPS.get()
    if operation in active:
        yield False
        return
    token = _ACTIVE_FAULT_OPS.set(active | {operation})
    try:
        yield True
    finally:
        _ACTIVE_FAULT_OPS.reset(token)


@contextlib.contextmanager
def suppress_client_faults() -> Iterator[None]:
    """Suppress client fault recording inside teardown operations (AC-26.1)."""
    token = _SUPPRESS_CLIENT_FAULTS.set(True)
    try:
        yield
    finally:
        _SUPPRESS_CLIENT_FAULTS.reset(token)


@contextlib.contextmanager
def suppress_not_found_faults() -> Iterator[None]:
    """Suppress ``NotFoundError`` client faults for expected-missing liveness probes."""
    token = _SUPPRESS_NOT_FOUND_FAULTS.set(True)
    try:
        yield
    finally:
        _SUPPRESS_NOT_FOUND_FAULTS.reset(token)


def client_fault_suppressed(exc: BaseException) -> bool:
    """Return True when ``exc`` should not be recorded as a client fault in this context."""
    if _SUPPRESS_CLIENT_FAULTS.get():
        return True
    return _SUPPRESS_NOT_FOUND_FAULTS.get() and isinstance(exc, NotFoundError)


def record_client_fault(operation: str, exc: BaseException, phase: str) -> tuple[str, str]:
    """Record one classified failing client or handle call in ``ate_env_client_faults_total``.

    Validates ``operation`` against :data:`CLIENT_FAULT_OPERATIONS` and
    classifies ``(exc, phase)`` via :func:`ate_env_rl.faults.classify_fault`.
    A no-op for Prometheus until client metrics or measure mode are enabled,
    and always a no-op without the ``metrics`` extra.
    """
    if operation not in CLIENT_FAULT_OPERATIONS:
        raise ValueError(
            f"operation must be one of {sorted(CLIENT_FAULT_OPERATIONS)}, got {operation!r}"
        )
    tier, category = classify_fault(exc, phase)
    if client_fault_suppressed(exc):
        return tier, category
    measure = is_measure_mode()
    if measure and not _ENABLED and _load_prom() is not None:
        enable_client_metrics()
    if _ENABLED:
        counter = _client_faults_counter()
        if counter is not None:
            counter.labels(operation=operation, tier=tier, category=category).inc()
    return tier, category


def _observe_extremes(name: str, doc: str, labelnames: list[str], labels: dict[str, str], seconds: float) -> None:
    """Keep the largest and smallest observation of a family in two gauges.

    A histogram holds counts per bucket, never an observation, so the report
    can only place the maximum inside the last non-empty bucket. The gauges
    ``<family>_max_seconds`` and ``<family>_min_seconds`` carry the exact
    values, per label set, over the process lifetime, as the histogram
    counters do. ``_EXTREME_VALUES`` lives on this module, so reloading the
    module resets both gauges from the next observation.
    """
    pair = _EXTREMES.get(name)
    if pair is None:
        with _LOCK:
            pair = _EXTREMES.get(name)
            if pair is None:
                prom = _load_prom()
                pair = (
                    _metric(prom.Gauge, name.removesuffix("_seconds") + "_max_seconds", doc + " (largest observation)", labelnames),
                    _metric(prom.Gauge, name.removesuffix("_seconds") + "_min_seconds", doc + " (smallest observation)", labelnames),
                )
                _EXTREMES[name] = pair
    mx, mn = pair[0].labels(**labels), pair[1].labels(**labels)
    k = (name, tuple(sorted(labels.items())))
    with _LOCK:
        v = _EXTREME_VALUES.get(k)
        if v is None:
            _EXTREME_VALUES[k] = (seconds, seconds)
            mx.set(seconds)
            mn.set(seconds)
        else:
            cur_max, cur_min = v
            new_max = cur_max
            new_min = cur_min
            changed = False
            if seconds > cur_max:
                new_max = seconds
                mx.set(seconds)
                changed = True
            if seconds < cur_min:
                new_min = seconds
                mn.set(seconds)
                changed = True
            if changed:
                _EXTREME_VALUES[k] = (new_max, new_min)


def _record_inmem_op(op: str, seconds: float, status: str) -> None:
    if not math.isfinite(seconds):
        return
    dur_s = max(0.0, float(seconds))
    with _SUMMARY_LOCK:
        entry = _RECORDED_OPS.get(op)
        if entry is None:
            entry = {
                "count": 0,
                "ok": 0,
                "error": 0,
                "cancelled": 0,
                "sum_s": 0.0,
                "max_s": 0.0,
                "min_s": None,
            }
            _RECORDED_OPS[op] = entry
        entry["count"] += 1
        entry[status if status in ("ok", "error", "cancelled") else "error"] += 1
        entry["sum_s"] += dur_s
        entry["max_s"] = max(entry["max_s"], dur_s)
        entry["min_s"] = dur_s if entry["min_s"] is None else min(entry["min_s"], dur_s)
        sketch = _RECORDED_OP_SKETCHES.get(op)
        if sketch is None:
            sketch = DDSketch()
            _RECORDED_OP_SKETCHES[op] = sketch
        sketch.add(dur_s)


def _record_inmem_subphase(
    phase: str, seconds: float, status: str, source: str
) -> None:
    if not math.isfinite(seconds):
        return
    dur_s = max(0.0, float(seconds))
    bounded_source = source if source in _ALLOWED_SOURCES else "direct"
    key = (phase, bounded_source)
    with _SUMMARY_LOCK:
        entry = _RECORDED_SUBPHASES.get(key)
        if entry is None:
            entry = {
                "phase": phase,
                "source": bounded_source,
                "count": 0,
                "ok": 0,
                "error": 0,
                "sum_s": 0.0,
                "max_s": 0.0,
                "min_s": None,
            }
            _RECORDED_SUBPHASES[key] = entry
        entry["count"] += 1
        if status == "ok":
            entry["ok"] += 1
        else:
            entry["error"] += 1
        entry["sum_s"] += dur_s
        entry["max_s"] = max(entry["max_s"], dur_s)
        entry["min_s"] = dur_s if entry["min_s"] is None else min(entry["min_s"], dur_s)
        sketch = _RECORDED_SUBPHASE_SKETCHES.get(key)
        if sketch is None:
            sketch = DDSketch()
            _RECORDED_SUBPHASE_SKETCHES[key] = sketch
        sketch.add(dur_s)


def _summary_path_configured() -> bool:
    return bool(os.environ.get("ENV_BENCH_METRICS_SUMMARY_PATH", "").strip())


def observe(op: str, seconds: float, status: str = "ok") -> None:
    """Record one client timing; a no-op until client metrics, measure mode, or summary export are enabled."""
    if not math.isfinite(seconds):
        return
    measure = is_measure_mode()
    if measure and not _ENABLED and _load_prom() is not None:
        enable_client_metrics()
    if not _ENABLED and not measure and not _summary_path_configured():
        return
    _record_inmem_op(op, seconds, status)
    if _ENABLED and op in CLIENT_FAMILIES:
        _histogram(op).labels(status=status).observe(seconds)
        name, doc = CLIENT_FAMILIES[op]
        _observe_extremes(name, doc, ["status"], {"status": status}, seconds)


def observe_subphase(
    phase: str,
    seconds: float,
    status: str = "ok",
    *,
    source: str = "direct",
) -> None:
    """Record one sub-phase timing (slot_wait, wire_claim, or ready_to_first_command)."""
    if not math.isfinite(seconds):
        return
    measure = is_measure_mode()
    if measure and not _ENABLED and _load_prom() is not None:
        enable_client_metrics()
    if not _ENABLED and not measure and not _summary_path_configured():
        return
    bounded_source = source if source in _ALLOWED_SOURCES else "direct"
    _record_inmem_subphase(phase, seconds, status, bounded_source)
    if _ENABLED and phase in SUBPHASE_FAMILIES:
        _subphase_histogram(phase).labels(
            status=status, source=bounded_source
        ).observe(seconds)
        name, doc = SUBPHASE_FAMILIES[phase]
        _observe_extremes(
            name, doc, ["status", "source"], {"status": status, "source": bounded_source}, seconds
        )


@contextlib.contextmanager
def timed(op: str) -> Iterator[None]:
    """Time the block into ``ate_env_client_<op>_seconds`` (status ok, error or cancelled)."""
    if not _ENABLED and not is_measure_mode() and not _summary_path_configured():
        yield
        return
    start = time.monotonic()
    status = "ok"
    try:
        yield
    except BaseException as e:
        status = status_of(e)
        raise
    finally:
        observe(op, time.monotonic() - start, status)


def get_recorded_summary(*, include_sketches: bool = True) -> dict[str, Any]:
    """Return a snapshot of recorded operation and sub-phase timings."""
    with _SUMMARY_LOCK:
        ops_copy = {k: dict(v) for k, v in _RECORDED_OPS.items()}
        sub_copy = {
            f"{phase}:{src}": dict(v) for (phase, src), v in _RECORDED_SUBPHASES.items()
        }
        if include_sketches:
            op_sketches = {
                k: sk.copy() for k, sk in _RECORDED_OP_SKETCHES.items() if k in ops_copy
            }
            sub_sketches = {
                f"{phase}:{src}": sk.copy()
                for (phase, src), sk in _RECORDED_SUBPHASE_SKETCHES.items()
                if f"{phase}:{src}" in sub_copy
            }
        else:
            op_sketches = {}
            sub_sketches = {}
    if not include_sketches:
        return {"ops": ops_copy, "subphases": sub_copy}
    ops = {k: _attach_sketch_fields(v, op_sketches.get(k)) for k, v in ops_copy.items()}
    subphases = {k: _attach_sketch_fields(v, sub_sketches.get(k)) for k, v in sub_copy.items()}
    return {"ops": ops, "subphases": subphases}


def reset_recorded_metrics() -> None:
    """Clear in-memory recorded operation and sub-phase summaries."""
    with _SUMMARY_LOCK:
        _RECORDED_OPS.clear()
        _RECORDED_SUBPHASES.clear()
        _RECORDED_OP_SKETCHES.clear()
        _RECORDED_SUBPHASE_SKETCHES.clear()


def merge_metrics_summaries(summaries: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Merge multiple worker ``metrics-summary.json`` payloads into one summary.

    Validates ``schema_version``, rejects duplicate non-empty ``worker_id`` or
    mismatched non-empty ``run_id``, and omits merged sketches for any family
    where a contributing worker with ``count > 0`` lacks a complete sketch.
    """
    ops: dict[str, dict[str, Any]] = {}
    op_sketches: dict[str, DDSketch | None] = {}
    op_incomplete: set[str] = set()
    op_missing_min: set[str] = set()
    subphases: dict[str, dict[str, Any]] = {}
    sub_sketches: dict[str, DDSketch | None] = {}
    sub_incomplete: set[str] = set()
    sub_missing_min: set[str] = set()
    seen_workers: set[str] = set()
    merged_run_id: str | None = None

    for summary in summaries:
        sv = summary.get("schema_version")
        if sv != METRICS_SUMMARY_SCHEMA_VERSION:
            raise ValueError(f"unsupported schema_version: {sv!r}")
        wid = summary.get("worker_id")
        if wid:
            wid_str = str(wid)
            if wid_str in seen_workers:
                raise ValueError(f"duplicate worker_id in metrics summaries: {wid_str!r}")
            seen_workers.add(wid_str)
        rid = summary.get("run_id")
        if rid:
            rid_str = str(rid)
            if merged_run_id is None:
                merged_run_id = rid_str
            elif merged_run_id != rid_str:
                raise ValueError(
                    f"mismatched run_id in metrics summaries: {merged_run_id!r} vs {rid_str!r}"
                )

        for op, raw in (summary.get("ops") or {}).items():
            if not isinstance(raw, Mapping):
                continue
            cur = ops.get(op)
            if cur is None:
                cur = {
                    "count": 0,
                    "ok": 0,
                    "error": 0,
                    "cancelled": 0,
                    "sum_s": 0.0,
                    "max_s": None,
                    "min_s": None,
                }
                ops[op] = cur
            raw_count = _strict_nonneg_int(raw.get("count", 0), f"ops[{op}].count")
            raw_ok = _strict_nonneg_int(raw.get("ok", 0), f"ops[{op}].ok")
            raw_error = _strict_nonneg_int(raw.get("error", 0), f"ops[{op}].error")
            raw_cancelled = _strict_nonneg_int(raw.get("cancelled", 0), f"ops[{op}].cancelled")
            if raw_error > raw_count:
                raise ValueError(f"ops[{op}].error ({raw_error}) exceeds count ({raw_count})")
            cur["count"] += raw_count
            cur["ok"] += raw_ok
            cur["error"] += raw_error
            cur["cancelled"] += raw_cancelled
            cur["sum_s"] += _strict_finite_nonneg_float(raw.get("sum_s", 0.0), f"ops[{op}].sum_s")
            if not math.isfinite(cur["sum_s"]):
                raise ValueError(f"ops[{op}].sum_s overflowed to non-finite value")
            raw_max = raw.get("max_s")
            raw_min = raw.get("min_s")
            if raw_count > 0 and raw_max is None:
                raise ValueError(f"ops[{op}] with count={raw_count} is missing max_s")
            mx = (
                _strict_finite_nonneg_float(raw_max, f"ops[{op}].max_s")
                if raw_max is not None
                else None
            )
            mn = (
                _strict_finite_nonneg_float(raw_min, f"ops[{op}].min_s")
                if raw_min is not None
                else None
            )
            if mn is not None and mx is not None and mn > mx:
                raise ValueError(f"ops[{op}] has min_s ({raw_min}) > max_s ({raw_max})")
            if raw_count > 0:
                if mx is not None:
                    cur["max_s"] = mx if cur["max_s"] is None else max(cur["max_s"], mx)
                if mn is not None:
                    if op not in op_missing_min:
                        cur["min_s"] = mn if cur["min_s"] is None else min(cur["min_s"], mn)
                else:
                    op_missing_min.add(op)
                    cur["min_s"] = None
            if raw_count > 0 and op not in op_incomplete:
                raw_sk = raw.get("sketch")
                if not isinstance(raw_sk, Mapping):
                    op_incomplete.add(op)
                    op_sketches.pop(op, None)
                else:
                    sk = DDSketch.from_dict(raw_sk)
                    if sk.count != raw_count:
                        op_incomplete.add(op)
                        op_sketches.pop(op, None)
                    elif op not in op_sketches or op_sketches[op] is None:
                        op_sketches[op] = sk
                    else:
                        op_sketches[op].merge(sk)

        for key, raw in (summary.get("subphases") or {}).items():
            if not isinstance(raw, Mapping):
                continue
            key_phase, _, key_src = key.partition(":")
            phase = str(raw.get("phase") or key_phase)
            src = str(raw.get("source") or key_src or "direct")
            norm_key = f"{phase}:{src}"
            cur = subphases.get(norm_key)
            if cur is None:
                cur = {
                    "phase": phase,
                    "source": src,
                    "count": 0,
                    "ok": 0,
                    "error": 0,
                    "sum_s": 0.0,
                    "max_s": None,
                    "min_s": None,
                }
                subphases[norm_key] = cur
            raw_count = _strict_nonneg_int(raw.get("count", 0), f"subphases[{norm_key}].count")
            raw_ok = _strict_nonneg_int(raw.get("ok", 0), f"subphases[{norm_key}].ok")
            raw_error = _strict_nonneg_int(raw.get("error", 0), f"subphases[{norm_key}].error")
            if raw_error > raw_count:
                raise ValueError(
                    f"subphases[{norm_key}].error ({raw_error}) exceeds count ({raw_count})"
                )
            cur["count"] += raw_count
            cur["ok"] += raw_ok
            cur["error"] += raw_error
            cur["sum_s"] += _strict_finite_nonneg_float(
                raw.get("sum_s", 0.0), f"subphases[{norm_key}].sum_s"
            )
            if not math.isfinite(cur["sum_s"]):
                raise ValueError(f"subphases[{norm_key}].sum_s overflowed to non-finite value")
            raw_max = raw.get("max_s")
            raw_min = raw.get("min_s")
            if raw_count > 0 and raw_max is None:
                raise ValueError(f"subphases[{norm_key}] with count={raw_count} is missing max_s")
            mx = (
                _strict_finite_nonneg_float(raw_max, f"subphases[{norm_key}].max_s")
                if raw_max is not None
                else None
            )
            mn = (
                _strict_finite_nonneg_float(raw_min, f"subphases[{norm_key}].min_s")
                if raw_min is not None
                else None
            )
            if mn is not None and mx is not None and mn > mx:
                raise ValueError(f"subphases[{norm_key}] has min_s ({raw_min}) > max_s ({raw_max})")
            if raw_count > 0:
                if mx is not None:
                    cur["max_s"] = mx if cur["max_s"] is None else max(cur["max_s"], mx)
                if mn is not None:
                    if norm_key not in sub_missing_min:
                        cur["min_s"] = mn if cur["min_s"] is None else min(cur["min_s"], mn)
                else:
                    sub_missing_min.add(norm_key)
                    cur["min_s"] = None
            if raw_count > 0 and norm_key not in sub_incomplete:
                raw_sk = raw.get("sketch")
                if not isinstance(raw_sk, Mapping):
                    sub_incomplete.add(norm_key)
                    sub_sketches.pop(norm_key, None)
                else:
                    sk = DDSketch.from_dict(raw_sk)
                    if sk.count != raw_count:
                        sub_incomplete.add(norm_key)
                        sub_sketches.pop(norm_key, None)
                    elif norm_key not in sub_sketches or sub_sketches[norm_key] is None:
                        sub_sketches[norm_key] = sk
                    else:
                        sub_sketches[norm_key].merge(sk)

    out: dict[str, Any] = {
        "schema_version": METRICS_SUMMARY_SCHEMA_VERSION,
        "ops": {
            k: _attach_sketch_fields(v, None if k in op_incomplete else op_sketches.get(k))
            for k, v in sorted(ops.items())
        },
        "subphases": {
            k: _attach_sketch_fields(v, None if k in sub_incomplete else sub_sketches.get(k))
            for k, v in sorted(subphases.items())
        },
    }
    if merged_run_id is not None:
        out["run_id"] = merged_run_id
    return out


def write_metrics_summary(
    path: str | Path | None = None,
    *,
    worker_id: str | None = None,
    run_id: str | None = None,
) -> Path | None:
    """Write ``metrics-summary.json`` with per-family DDSketch quantiles.

    If ``path`` is omitted, reads ``ENV_BENCH_METRICS_SUMMARY_PATH`` and
    returns ``None`` when unset. When ``path`` points to an existing directory
    (or is a ``str`` ending with a path separator), writes
    ``metrics-summary.json`` (or ``metrics-summary-<worker_id>.json`` if
    ``worker_id`` is set) inside it. Note that ``pathlib.Path`` strips trailing
    separators, so a nonexistent ``Path`` is treated as a file path unless the
    directory already exists.

    Raises ``ValueError`` if ``worker_id`` contains path separators or ``..``.
    Files are written atomically with mode ``0o644`` (masked by process umask).
    """
    raw_target = (
        str(path).strip()
        if path is not None
        else os.environ.get("ENV_BENCH_METRICS_SUMMARY_PATH", "").strip()
    )
    if not raw_target:
        return None
    ctx = get_bench_context()
    resolved_worker = worker_id if worker_id is not None else ctx.get("worker")
    if resolved_worker is not None:
        resolved_worker = str(resolved_worker)
        if resolved_worker:
            _validate_worker_id(resolved_worker)
        else:
            resolved_worker = None

    target = Path(raw_target)
    is_dir_target = (
        raw_target.endswith(os.sep)
        or (os.altsep is not None and raw_target.endswith(os.altsep))
        or (target.exists() and target.is_dir())
    )
    if is_dir_target:
        base_dir = target
        filename = (
            f"metrics-summary-{resolved_worker}.json"
            if resolved_worker
            else "metrics-summary.json"
        )
        target = base_dir / filename
        if target.resolve().parent != base_dir.resolve():
            raise ValueError(f"worker_id {resolved_worker!r} escapes target directory {base_dir}")

    snap = get_recorded_summary()
    payload: dict[str, Any] = {
        "schema_version": METRICS_SUMMARY_SCHEMA_VERSION,
        "generated_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "ops": snap["ops"],
        "subphases": snap["subphases"],
    }
    resolved_run = run_id or ctx.get("run")
    if resolved_run:
        payload["run_id"] = str(resolved_run)
    if resolved_worker:
        payload["worker_id"] = resolved_worker

    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_name: str | None = None
    fd: int | None = None
    for _ in range(32):
        candidate = str(target.parent / f".metrics-summary-{secrets.token_hex(8)}.tmp")
        try:
            fd = os.open(candidate, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
            tmp_name = candidate
            break
        except FileExistsError:
            continue
    if fd is None or tmp_name is None:
        raise RuntimeError(f"failed to allocate temporary summary file in {target.parent}")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2, sort_keys=True, allow_nan=False)
            f.write("\n")
        os.replace(tmp_name, target)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp_name)
        raise
    return target


def render_prometheus() -> str:
    """Render Prometheus text format from prometheus_client or the in-memory summary."""
    prom = _load_prom()
    if prom is not None and _ENABLED:
        raw: bytes = prom.generate_latest(prom.REGISTRY)
        text = raw.decode("utf-8", errors="replace")
        if text.strip():
            return text
    lines: list[str] = []
    snap = get_recorded_summary(include_sketches=False)
    base = lambda fam: fam.removesuffix("_seconds")  # noqa: E731
    for op, stats in sorted(snap["ops"].items()):
        if op in SUBPHASE_FAMILIES and any(k.startswith(f"{op}:") for k in snap["subphases"]):
            # The handle records these under the sub-phase family (status,
            # source); one TYPE block per metric name, so they render below.
            continue
        fam = CLIENT_FAMILIES.get(op, (f"ate_env_client_{op}_seconds", f"Client {op} latency"))[0]
        lines.append(f"# TYPE {fam} histogram")
        for st in ("ok", "error", "cancelled"):
            cnt = stats.get(st, 0)
            if cnt > 0 or st == "ok":
                lines.append(f'{fam}_count{{status="{st}"}} {cnt}')
        lines.append(f'{fam}_sum {stats["sum_s"]:.6f}')
        lines.append(f'{base(fam)}_max_seconds {stats["max_s"]:.6f}')
        if stats.get("min_s") is not None:
            lines.append(f'{base(fam)}_min_seconds {stats["min_s"]:.6f}')
    seen_type: set[str] = set()
    for (_key, stats) in sorted(snap["subphases"].items()):
        phase = stats["phase"]
        src = stats["source"]
        fam = SUBPHASE_FAMILIES.get(
            phase, (f"ate_env_client_{phase}_seconds", f"Subphase {phase} latency")
        )[0]
        if fam not in seen_type:
            seen_type.add(fam)
            lines.append(f"# TYPE {fam} histogram")
        for st in ("ok", "error"):
            cnt = stats.get(st, 0)
            if cnt > 0 or st == "ok":
                lines.append(f'{fam}_count{{source="{src}",status="{st}"}} {cnt}')
        lines.append(f'{fam}_sum{{source="{src}"}} {stats["sum_s"]:.6f}')
        lines.append(f'{base(fam)}_max_seconds{{source="{src}"}} {stats["max_s"]:.6f}')
        if stats.get("min_s") is not None:
            lines.append(f'{base(fam)}_min_seconds{{source="{src}"}} {stats["min_s"]:.6f}')
    return "\n".join(lines) + ("\n" if lines else "")


def flush_step_events(
    step: int | None = None,
    *,
    events_path: str | Path | None = None,
    run_id: str | None = None,
    job: str | None = None,
) -> list[dict[str, Any]]:
    """Flush aggregated step-boundary summary events to ENV_BENCH_EVENTS_PATH if configured."""
    snap = get_recorded_summary(include_sketches=False)
    ctx = get_bench_context()
    resolved_run = run_id or ctx.get("run") or "bench-run"
    resolved_job = job or ctx.get("job")
    resolved_step = step if step is not None else ctx.get("step", 0)
    ts_now = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

    events: list[dict[str, Any]] = []
    for op, stats in sorted(snap["ops"].items()):
        count = int(stats["count"])
        if count <= 0:
            continue
        sum_ms = round(stats["sum_s"] * 1000.0, 3)
        max_ms = round(stats["max_s"] * 1000.0, 3)
        mean_ms = round(sum_ms / count, 3)
        ev: dict[str, Any] = {
            "schema_version": "v1",
            "ts": ts_now,
            "run": str(resolved_run),
            "event": op,
            "dur_ms": sum_ms,
            "ok": stats["error"] == 0,
            "count": count,
            "metrics": {
                "count": float(count),
                "dur_ms_sum": sum_ms,
                "dur_ms_mean": mean_ms,
                "dur_ms_max": max_ms,
                "errors": float(stats["error"]),
            },
        }
        if resolved_job:
            ev["job"] = str(resolved_job)
        if resolved_step is not None:
            ev["step"] = int(resolved_step)
        events.append(ev)

    for _key, stats in sorted(snap["subphases"].items()):
        count = int(stats["count"])
        if count <= 0:
            continue
        sum_ms = round(stats["sum_s"] * 1000.0, 3)
        max_ms = round(stats["max_s"] * 1000.0, 3)
        mean_ms = round(sum_ms / count, 3)
        ev = {
            "schema_version": "v1",
            "ts": ts_now,
            "run": str(resolved_run),
            "event": stats["phase"],
            "source": stats["source"],
            "dur_ms": sum_ms,
            "ok": stats["error"] == 0,
            "count": count,
            "metrics": {
                "count": float(count),
                "dur_ms_sum": sum_ms,
                "dur_ms_mean": mean_ms,
                "dur_ms_max": max_ms,
                "errors": float(stats["error"]),
            },
        }
        if resolved_job:
            ev["job"] = str(resolved_job)
        if resolved_step is not None:
            ev["step"] = int(resolved_step)
        events.append(ev)

    target_raw = (
        str(events_path).strip()
        if events_path is not None
        else os.environ.get("ENV_BENCH_EVENTS_PATH", "").strip()
    )
    if target_raw and events:
        target = Path(target_raw)
        with _SUMMARY_LOCK:
            target.parent.mkdir(parents=True, exist_ok=True)
            with target.open("a", encoding="utf-8") as f:
                for ev in events:
                    f.write(json.dumps(ev, separators=(",", ":")) + "\n")
    return events
