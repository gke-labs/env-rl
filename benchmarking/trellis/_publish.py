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

"""SSOT extraction, offline GCS receipt verification, report linting, and Gate 3 (TB-10..TB-13)."""

from __future__ import annotations

import datetime
import hashlib
import math
import os
import re
import stat
import tempfile
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from ._bundle import scan_tree_for_symlinks_and_specials
from ._io import (
    CheckResult,
    InputFormatError,
    InputParseError,
    NonRegularFileError,
    canonical_json_bytes,
    check_folder_name,
    hash_file_digests,
    is_finite_number,
    is_strict_int,
    load_json_file,
    open_regular_rb,
    parse_rfc3339,
    reject_nul_path,
    round6,
)

SSOT_SCHEMA_VERSION = "trellis-ssot-v1"
GCS_RECEIPT_SCHEMA_VERSION = "trellis-gcs-receipt-v1"
GATE3_AUDIT_SCHEMA_VERSION = "trellis-gate3-audit-v1"

SSOT_CORE_KEYS: tuple[str, ...] = (
    "schema_version",
    "profile",
    "cache_mode",
    "arms",
    "denominators",
    "metrics",
    "gates",
    "external_inputs",
)

_PASS2_GATE_PREFIXES = ("TB-11:", "TB-12:", "TB-13:")

_HEX64_RE = re.compile(r"\A[0-9a-f]{64}\Z", re.ASCII)
_GEN_RE = re.compile(r"\A[1-9][0-9]*\Z", re.ASCII)
_BUCKET_RE = re.compile(r"\A[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]\Z", re.ASCII)

# Report linting regexes.
_FENCE_OPEN_RE = re.compile(r"^[ \t]*(`{3,}|~{3,})[^\n]*$")
_REF_COMMENT_RE = re.compile(
    r"(?m)^[ \t]*\[(?:\/\/|comment)\]:[ \t]*(?:#|<>)[ \t]*(?:\([^\n]*\)|\"[^\n]*\"|'[^\n]*')[ \t]*$",
    re.IGNORECASE,
)
_HTML_COMMENT_RE = re.compile(r"<!--(.*?)-->", re.DOTALL)
_STRICT_SSOT_TAG_RE = re.compile(
    r"\A<!-- ssot:(?P<key>[A-Za-z0-9_.-]+)=(?P<val>[-+]?(?:\d+(?:\.\d+)?|\.\d+)(?:[eE][-+]?\d+)?) -->\Z",
    re.ASCII,
)
_HTML_TAG_RE = re.compile(r"<(/?)([a-zA-Z][a-zA-Z0-9-]*)(\b[^>]*?)?(/?)>", re.DOTALL)
_HIDDEN_ATTR_RE = re.compile(
    r"(?:^|\s)hidden(?:\s*=|\s|$)"
    r"|style\s*=\s*(?:\"[^\"]*(?:display\s*:\s*none|visibility\s*:\s*hidden|opacity\s*:\s*0(?:\.0+)?(?![0-9.]))[^\"]*\""
    r"|'[^']*(?:display\s*:\s*none|visibility\s*:\s*hidden|opacity\s*:\s*0(?:\.0+)?(?![0-9.]))[^']*'"
    r"|[^\s>]*?(?:display\s*:\s*none|visibility\s*:\s*hidden|opacity\s*:\s*0(?:\.0+)?(?![0-9.])))",
    re.IGNORECASE | re.DOTALL,
)
_ALWAYS_HIDDEN_TAGS = frozenset({"template", "script", "style"})
# Visible number immediately preceding an SSOT tag on the SAME line (horizontal whitespace only).
# Matched emphasis wrappers (** or *) or bare number; rejects 10*0.42, -*0.42, **0.42, 1:0.42.
_VISIBLE_BEFORE_TAG_RE = re.compile(
    r"(?:^|(?<=[\s(|\[>]))"
    r"(?:"
    r"(?P<wrap>\*\*|\*|`)(?P<wnum>[-+]?(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?(?:[eE][-+]?\d+)?)(?P<wpct>%)?(?P=wrap)"
    r"|"
    r"(?P<num>[-+]?(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?(?:[eE][-+]?\d+)?)(?P<pct>%)?"
    r")[ \t]*$"
)


def _is_rate_or_ratio_metric(key: str) -> bool:
    return key.startswith("t5_") or "_ratio" in key


def _canonical_dict(obj: Any) -> Any:
    if isinstance(obj, Mapping):
        return {k: _canonical_dict(obj[k]) for k in sorted(obj.keys())}
    return obj


def compute_ssot_core_sha256(ssot: Mapping[str, Any]) -> str:
    """Compute SHA-256 of canonical UTF-8 JSON over the explicit SSOT_CORE_KEYS allowlist."""
    core = {k: ssot[k] for k in SSOT_CORE_KEYS}
    return hashlib.sha256(canonical_json_bytes(core)).hexdigest()


def build_ssot(
    *,
    profile: str,
    cache_mode: str,
    arms: Mapping[str, Mapping[str, Any]],
    denominators: Mapping[str, Any],
    metrics: Mapping[str, Any],
    checks: Sequence[CheckResult],
    external_input_hashes: Mapping[str, str] | None = None,
    publish_gate_status: str = "PUBLISH_GATE_BLOCKED",
    audit: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Build deterministic canonical trellis-ssot-v1 payload (TB-10)."""
    seen_keys: set[str] = set()
    gates: dict[str, str] = {}
    for chk in sorted(checks, key=lambda c: c.key):
        if chk.key in seen_keys:
            raise ValueError(f"duplicate check key in SSOT: {chk.key!r}")
        seen_keys.add(chk.key)
        if chk.key.startswith(_PASS2_GATE_PREFIXES):
            continue
        gates[chk.key] = chk.status

    clean_arms: dict[str, dict[str, Any]] = {}
    for arm_name in sorted(arms.keys()):
        raw = arms[arm_name]
        clean_arms[arm_name] = {
            "run": str(raw.get("run", "")),
            "reported_tasks": int(raw.get("reported_tasks", 0)),
            "reported_failed": int(raw.get("reported_failed", 0)),
            "logical_tasks": int(raw.get("logical_tasks", 0)),
            "logical_failed": int(raw.get("logical_failed", 0)),
            "has_traces": bool(raw.get("has_traces", False)),
        }

    clean_metrics: dict[str, float] = {}
    for k in sorted(metrics.keys()):
        v = metrics[k]
        if not is_finite_number(v):
            raise ValueError(f"non-finite SSOT metric {k!r}: {v!r}")
        clean_metrics[k] = round6(float(v))

    clean_denoms: dict[str, Any] = _canonical_dict(denominators)
    clean_ext: dict[str, str] = (
        {k: external_input_hashes[k] for k in sorted(external_input_hashes.keys())}
        if external_input_hashes
        else {}
    )

    ssot: dict[str, Any] = {
        "schema_version": SSOT_SCHEMA_VERSION,
        "profile": profile,
        "cache_mode": cache_mode,
        "arms": clean_arms,
        "denominators": clean_denoms,
        "metrics": clean_metrics,
        "gates": gates,
        "external_inputs": clean_ext,
    }
    ssot["ssot_core_sha256"] = compute_ssot_core_sha256(ssot)
    ssot["publish_gate_status"] = publish_gate_status
    ssot["audit"] = dict(audit) if audit else {}
    return ssot


def validate_ssot_out_path(
    ssot_out: Path,
    *,
    bundle_dir: Path,
    input_paths: Sequence[Path],
) -> None:
    """Reject --ssot-out inside --bundle-dir, symlinked, non-regular, or aliasing any input/bundle file."""
    reject_nul_path(ssot_out, label="--ssot-out")
    reject_nul_path(bundle_dir, label="--bundle-dir")
    if ssot_out.is_symlink():
        raise InputFormatError(f"--ssot-out {ssot_out} must not be a symlink")
    try:
        out_st = os.lstat(ssot_out)
    except FileNotFoundError:
        out_st = None
    except OSError as exc:
        raise InputFormatError(f"--ssot-out {ssot_out}: cannot stat: {exc}") from exc
    if out_st is not None and not stat.S_ISREG(out_st.st_mode):
        raise InputFormatError(
            f"--ssot-out ({ssot_out}) exists and is not a regular file"
        )

    out_resolved = ssot_out.resolve()
    bundle_resolved = bundle_dir.resolve()
    inside_bundle = False
    try:
        out_resolved.relative_to(bundle_resolved)
        inside_bundle = True
    except ValueError:
        pass
    if inside_bundle:
        raise InputFormatError(
            f"--ssot-out ({ssot_out}) must not resolve inside --bundle-dir ({bundle_dir})"
        )

    for inp in input_paths:
        reject_nul_path(inp, label="input_path")
        if out_resolved == inp.resolve():
            raise InputFormatError(f"--ssot-out ({ssot_out}) aliases input file {inp}")
        if out_st is not None and inp.exists():
            try:
                if os.path.samefile(ssot_out, inp):
                    raise InputFormatError(
                        f"--ssot-out ({ssot_out}) aliases input file {inp}"
                    )
            except OSError:
                pass

    if out_st is not None and bundle_dir.is_dir():
        for root_str, _, files in os.walk(bundle_dir, followlinks=False):
            for fname in files:
                bf = Path(root_str) / fname
                try:
                    if os.path.samefile(ssot_out, bf):
                        raise InputFormatError(
                            f"--ssot-out ({ssot_out}) hardlinks bundle evidence file {bf}"
                        )
                except OSError:
                    pass


def write_ssot_atomic(ssot_out: Path, ssot: Mapping[str, Any]) -> None:
    """Write canonical SSOT JSON atomically via temp file + os.replace."""
    data = canonical_json_bytes(ssot) + b"\n"
    ssot_out.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=".ssot-", suffix=".tmp", dir=str(ssot_out.parent)
    )
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, ssot_out)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def _is_safe_rel_manifest_path(rel: Any) -> bool:
    """Allow normal relative POSIX paths including '..foo', rejecting '..', '../', leading '/', NUL."""
    if not isinstance(rel, str) or not rel or "\x00" in rel:
        return False
    if rel.startswith("/") or "\\" in rel or "//" in rel:
        return False
    parts = rel.split("/")
    for part in parts:
        if part in ("", ".", ".."):
            return False
    return True


def verify_gcs_receipt(
    bundle_dir: Path,
    receipt_path: Path,
    *,
    bundle_has_traces: bool,
) -> tuple[CheckResult, str | None]:
    """Offline verification of gcs_verification_receipt.json against local bundle bytes (TB-11)."""
    key = "TB-11:gcs_receipt"
    try:
        _, receipt_sha256, _ = hash_file_digests(
            receipt_path, label="gcs_verification_receipt.json"
        )
        doc = load_json_file(receipt_path, label="gcs_verification_receipt.json")
    except (InputParseError, InputFormatError):
        raise
    except NonRegularFileError as exc:
        return CheckResult(key=key, status="FAIL", detail=str(exc)), None

    if not isinstance(doc, Mapping):
        return CheckResult(
            key=key, status="FAIL", detail="GCS receipt must be a JSON object"
        ), None

    errors: list[str] = []
    if doc.get("schema_version") != GCS_RECEIPT_SCHEMA_VERSION:
        errors.append(
            f"schema_version must be {GCS_RECEIPT_SCHEMA_VERSION!r}, got {doc.get('schema_version')!r}"
        )

    bucket = doc.get("bucket")
    if not isinstance(bucket, str) or not _BUCKET_RE.fullmatch(bucket):
        errors.append(f"invalid GCS bucket name {bucket!r}")

    prefix = doc.get("prefix")
    if not isinstance(prefix, str) or not prefix:
        errors.append("prefix must be a non-empty string")
    elif (
        "/" in prefix
        or "\\" in prefix
        or any(ord(ch) < 32 or ord(ch) == 127 or ch.isspace() for ch in prefix)
        or prefix in (".", "..")
    ):
        errors.append(f"unsafe GCS prefix {prefix!r}: must be a single folder segment")
    else:
        traced_suffix, folder_err = check_folder_name(prefix)
        if folder_err is not None:
            errors.append(folder_err)
        elif traced_suffix != bundle_has_traces:
            errors.append(
                f"prefix _traced suffix ({traced_suffix}) disagrees with bundle trace evidence "
                f"({bundle_has_traces})"
            )

    bad_tree = scan_tree_for_symlinks_and_specials(bundle_dir)
    if bad_tree:
        errors.append(f"symlinks/special files in bundle: {'; '.join(bad_tree[:3])}")

    objects = doc.get("objects")
    if not isinstance(objects, list) or not objects:
        errors.append("objects must be a non-empty list")
        return CheckResult(
            key=key, status="FAIL", detail="; ".join(errors[:5])
        ), receipt_sha256

    # Discover all local regular files excluding top-level dot-entries (matching bench upload)
    # and the active receipt file when it lives inside bundle_dir.
    receipt_resolved = receipt_path.resolve()
    local_files: dict[str, Path] = {}
    for root_str, dirs, files in os.walk(bundle_dir, followlinks=False):
        root_p = Path(root_str)
        if root_p == bundle_dir:
            dirs[:] = [d for d in sorted(dirs) if not d.startswith(".")]
        else:
            dirs.sort()
        files.sort()
        for fname in files:
            fpath = root_p / fname
            if fpath.is_symlink():
                continue
            rel = fpath.relative_to(bundle_dir).as_posix()
            if "/" not in rel and rel.startswith("."):
                continue
            if fpath.resolve() == receipt_resolved:
                continue
            local_files[rel] = fpath

    seen_paths: set[str] = set()
    clean_prefix = prefix if isinstance(prefix, str) else ""
    for idx, obj in enumerate(objects):
        if not isinstance(obj, Mapping):
            errors.append(f"objects[{idx}]: expected object")
            continue
        rel = obj.get("path")
        if not _is_safe_rel_manifest_path(rel):
            errors.append(f"objects[{idx}]: unsafe relative path {rel!r}")
            continue
        if rel in seen_paths:
            errors.append(f"objects[{idx}]: duplicate path {rel!r}")
            continue
        seen_paths.add(rel)

        expected_uri = f"gs://{bucket}/{clean_prefix}/{rel}"
        gcs_uri = obj.get("gcs_uri")
        if gcs_uri != expected_uri:
            errors.append(f"objects[{idx}]: gcs_uri {gcs_uri!r} != {expected_uri!r}")

        gen = obj.get("generation")
        if not isinstance(gen, str) or not _GEN_RE.fullmatch(gen):
            errors.append(
                f"objects[{idx}]: generation must match ^[1-9][0-9]*$, got {gen!r}"
            )

        want_size = obj.get("size_bytes")
        want_sha = obj.get("sha256")
        want_md5 = obj.get("md5_base64")
        if not is_strict_int(want_size) or want_size < 0:
            errors.append(f"objects[{idx}]: size_bytes must be int >= 0")
            continue
        if not isinstance(want_sha, str) or not _HEX64_RE.fullmatch(want_sha):
            errors.append(f"objects[{idx}]: sha256 must be lowercase 64-hex")
            continue
        if not isinstance(want_md5, str) or not want_md5.strip():
            errors.append(f"objects[{idx}]: md5_base64 must be non-empty string")
            continue

        if rel not in local_files:
            errors.append(f"objects[{idx}]: path {rel!r} missing from local bundle")
            continue

        try:
            got_size, got_sha, got_md5 = hash_file_digests(local_files[rel], label=rel)
        except NonRegularFileError as exc:
            errors.append(f"objects[{idx}]: {exc}")
            continue
        if got_size != want_size:
            errors.append(f"{rel}: size_bytes {got_size} != receipt {want_size}")
        if got_sha != want_sha:
            errors.append(f"{rel}: sha256 {got_sha} != receipt {want_sha}")
        if got_md5 != want_md5:
            errors.append(f"{rel}: md5_base64 {got_md5} != receipt {want_md5}")

    uncovered = sorted(set(local_files.keys()) - seen_paths)
    if uncovered:
        errors.append(f"local bundle files missing from GCS receipt: {uncovered[:5]}")

    if errors:
        return CheckResult(
            key=key, status="FAIL", detail="; ".join(errors[:5])
        ), receipt_sha256
    return (
        CheckResult(
            key=key,
            status="PASS",
            detail=(
                f"offline local-vs-receipt verified {len(seen_paths)} files under "
                f"gs://{bucket}/{clean_prefix}/"
            ),
        ),
        receipt_sha256,
    )


def _strip_fenced_and_indented_code(text: str) -> str:
    """Statefully strip fenced code blocks (``` / ~~~, including unclosed), indented code, and inline code tags."""
    out_lines: list[str] = []
    in_fence_char = ""
    in_fence_len = 0
    for line in text.split("\n"):
        if not in_fence_char:
            m = _FENCE_OPEN_RE.match(line)
            if m is not None:
                marker = m.group(1)
                in_fence_char = marker[0]
                in_fence_len = len(marker)
                out_lines.append("")
                continue
            if line.startswith(("    ", "\t")) and not re.match(
                r"^[ \t]*(?:[-*+]|\d+[.)])[ \t]+", line
            ):
                out_lines.append("")
                continue
            out_lines.append(line)
        else:
            stripped = line.strip()
            if len(stripped) >= in_fence_len and set(stripped) == {in_fence_char}:
                in_fence_char = ""
                in_fence_len = 0
            out_lines.append("")
    joined = "\n".join(out_lines)
    # Strip inline code spans that contain HTML comments/tags (so tags inside `...` are ignored),
    # while keeping plain inline code numbers like `1,050.0` before an external SSOT tag.
    res: list[str] = []
    i = 0
    n = len(joined)
    while i < n:
        if joined[i] == "`":
            j = i
            while j < n and joined[j] == "`":
                j += 1
            ticks = joined[i:j]
            end = joined.find(ticks, j)
            if end != -1:
                span = joined[i : end + len(ticks)]
                if "<!--" in span or "<" in span:
                    res.append("\n" * span.count("\n"))
                else:
                    res.append(span)
                i = end + len(ticks)
                continue
            res.append(ticks)
            i = j
        else:
            res.append(joined[i])
            i += 1
    return "".join(res)


def _strip_hidden_html_blocks(text: str) -> str:
    """Statefully strip nested hidden HTML elements (hidden, display:none, visibility:hidden, opacity:0, template, script, style)."""
    out: list[str] = []
    pos = 0
    hidden_stack: list[str] = []
    for m in _HTML_TAG_RE.finditer(text):
        start, end = m.span()
        if not hidden_stack:
            out.append(text[pos:start])
        else:
            out.append("\n" * text[pos:start].count("\n"))
        is_close = bool(m.group(1))
        tag = m.group(2).lower()
        attrs = m.group(3) or ""
        is_self_close = bool(m.group(4))
        if hidden_stack:
            if is_close:
                if tag == hidden_stack[-1]:
                    hidden_stack.pop()
            elif not is_self_close and tag == hidden_stack[-1]:
                hidden_stack.append(tag)
            out.append("\n" * text[start:end].count("\n"))
        else:
            is_hidden = not is_close and (
                tag in _ALWAYS_HIDDEN_TAGS or _HIDDEN_ATTR_RE.search(attrs) is not None
            )
            if is_hidden:
                if not is_self_close:
                    hidden_stack.append(tag)
                out.append("\n" * text[start:end].count("\n"))
            else:
                out.append(text[start:end])
        pos = end
    if not hidden_stack:
        out.append(text[pos:])
    else:
        out.append("\n" * text[pos:].count("\n"))
    return "".join(out)


def _strip_hidden_and_non_visible_markdown(text: str) -> tuple[str, list[str]]:
    """Normalize CRLF, strip code/hidden HTML/ref comments/non-SSOT comments; return (visible, malformed_errors)."""
    norm = text.replace("\r\n", "\n").replace("\r", "\n")
    out = _strip_fenced_and_indented_code(norm)
    out = _REF_COMMENT_RE.sub("", out)
    out = _strip_hidden_html_blocks(out)

    malformed: list[str] = []

    def _handle_comment(m: re.Match[str]) -> str:
        full = m.group(0)
        body = m.group(1)
        if re.match(r"\A\s*ssot:", body):
            if "\n" in body or "<!--" in body or ">" in body:
                line_no = out[: m.start()].count("\n") + 1
                malformed.append(f"line {line_no}: malformed SSOT tag {full!r}")
                return "\n" * full.count("\n")
            return full
        return "\n" * full.count("\n")

    out = _HTML_COMMENT_RE.sub(_handle_comment, out)
    # Strip any unclosed HTML comment to EOF.
    unclosed = out.find("<!--")
    while unclosed != -1:
        end = out.find("-->", unclosed + 4)
        if end == -1:
            tail = out[unclosed:]
            if re.match(r"\A<!--\s*ssot:", tail):
                line_no = out[:unclosed].count("\n") + 1
                malformed.append(f"line {line_no}: unclosed SSOT tag")
            out = out[:unclosed]
            break
        unclosed = out.find("<!--", end + 3)
    return out, malformed


def lint_report_against_ssot(
    report_text: str,
    ssot: Mapping[str, Any],
    *,
    tolerance: float = 1e-6,
    require_run_ids: Sequence[str] | None = None,
) -> CheckResult:
    """Lint rendered Markdown report against ssot['metrics'] with strict visibility rules (TB-12)."""
    key = "TB-12:report_lint"
    if not is_finite_number(tolerance) or float(tolerance) < 0.0:
        return CheckResult(
            key=key,
            status="FAIL",
            detail=f"tolerance must be a finite number >= 0, got {tolerance!r}",
        )
    tol_f = float(tolerance)
    if not isinstance(report_text, str) or not report_text.strip():
        return CheckResult(key=key, status="FAIL", detail="report Markdown is empty")
    if not isinstance(ssot, Mapping):
        return CheckResult(key=key, status="FAIL", detail="ssot must be a JSON object")
    metrics = ssot.get("metrics")
    if not isinstance(metrics, Mapping):
        return CheckResult(
            key=key, status="FAIL", detail="ssot.metrics must be an object"
        )

    visible, malformed_errs = _strip_hidden_and_non_visible_markdown(report_text)
    errors: list[str] = list(malformed_errs)

    # Check that visible text (without SSOT comments or HTML tags) is non-empty.
    visible_plain = _HTML_TAG_RE.sub(" ", _HTML_COMMENT_RE.sub("", visible))
    if not visible_plain.strip():
        return CheckResult(
            key=key, status="FAIL", detail="report Markdown has no visible text"
        )

    seen_tags: dict[str, int] = {}

    for line_no, line in enumerate(visible.split("\n"), start=1):
        for raw_m in _HTML_COMMENT_RE.finditer(line):
            raw_tag = raw_m.group(0)
            strict_m = _STRICT_SSOT_TAG_RE.fullmatch(raw_tag)
            if strict_m is None:
                errors.append(f"line {line_no}: malformed SSOT tag {raw_tag!r}")
                continue
            mkey = strict_m.group("key")
            tag_val_str = strict_m.group("val")
            try:
                tag_val = float(tag_val_str)
            except ValueError:
                errors.append(f"line {line_no}: non-numeric tag value {tag_val_str!r}")
                continue
            if not math.isfinite(tag_val):
                errors.append(f"line {line_no}: non-finite tag value {tag_val_str!r}")
                continue

            if mkey not in metrics:
                errors.append(f"line {line_no}: unknown SSOT metric key {mkey!r}")
                continue
            actual = metrics[mkey]
            if not is_finite_number(actual):
                errors.append(f"line {line_no}: SSOT metric {mkey!r} is non-numeric")
                continue
            actual_f = float(actual)

            prefix = line[: raw_m.start()]
            vis_m = _VISIBLE_BEFORE_TAG_RE.search(prefix)
            if vis_m is None:
                errors.append(
                    f"line {line_no}: SSOT tag {mkey!r} has no valid adjacent visible number"
                )
                continue

            raw_num = (
                vis_m.group("wnum")
                if vis_m.group("wnum") is not None
                else vis_m.group("num")
            )
            raw_pct = (
                vis_m.group("wpct")
                if vis_m.group("wnum") is not None
                else vis_m.group("pct")
            )
            num_str = raw_num.replace(",", "")
            has_pct = raw_pct == "%"
            if has_pct and not _is_rate_or_ratio_metric(mkey):
                errors.append(
                    f"line {line_no}: percent scaling not allowed for non-rate/ratio metric {mkey!r}"
                )
                continue
            try:
                vis_raw = float(num_str)
            except ValueError:
                errors.append(
                    f"line {line_no}: cannot parse visible number {num_str!r}"
                )
                continue
            if not math.isfinite(vis_raw):
                errors.append(f"line {line_no}: non-finite visible number {num_str!r}")
                continue

            # Explicit percent scaling: if visible has '%', compare vis/100 against actual.
            vis_val = vis_raw / 100.0 if has_pct else vis_raw
            # Direct comparison against actual (no chained double-tolerance).
            if mkey in seen_tags:
                errors.append(f"line {line_no}: duplicate SSOT tag for metric {mkey!r}")
            elif abs(tag_val - actual_f) > tol_f:
                errors.append(
                    f"line {line_no}: tag {mkey}={tag_val} drifts from SSOT {actual_f}"
                )
            elif abs(vis_val - actual_f) > tol_f:
                errors.append(
                    f"line {line_no}: visible {raw_num}{raw_pct or ''} "
                    f"(={vis_val}) for {mkey!r} drifts from SSOT {actual_f}"
                )
            else:
                seen_tags[mkey] = 1

    # Every metric in ssot["metrics"] must be tagged in the report.
    missing_metrics = sorted(k for k in metrics if k not in seen_tags)
    if missing_metrics:
        errors.append(f"SSOT metrics missing from report tags: {missing_metrics[:5]}")

    # Token-bounded run ID check on visible text (with SSOT comments & HTML tags stripped).
    if require_run_ids:
        for rid in require_run_ids:
            pat = re.compile(
                rf"(?:^|[^A-Za-z0-9_-]){re.escape(rid)}(?:$|[^A-Za-z0-9_-])"
            )
            if pat.search(visible_plain) is None:
                errors.append(
                    f"required run ID {rid!r} missing from visible report text"
                )

    if errors:
        return CheckResult(key=key, status="FAIL", detail="; ".join(errors[:5]))
    return CheckResult(
        key=key,
        status="PASS",
        detail=f"verified {len(seen_tags)} SSOT metric tags in visible Markdown",
    )


def _canonical_model_id(name: str) -> str:
    """Normalize model identifier by stripping optional vendor prefix (e.g. google/...)."""
    norm = name.strip().lower()
    if "/" in norm:
        norm = norm.rsplit("/", 1)[-1].strip()
    return norm


def verify_gate3_audit_receipt(
    audit_path: Path,
    *,
    ssot: Mapping[str, Any],
    expected_gcs_receipt_sha256: str | None,
    expected_report_sha256: str | None,
) -> tuple[CheckResult, dict[str, Any]]:
    """Verify unsigned self-attested trellis-gate3-audit-v1 receipt (TB-13)."""
    key = "TB-13:gate3_audit"
    try:
        doc = load_json_file(audit_path, label="gate3_audit.json")
    except (InputParseError, InputFormatError):
        raise
    except NonRegularFileError as exc:
        return CheckResult(key=key, status="FAIL", detail=str(exc)), {}

    if not isinstance(doc, Mapping):
        return CheckResult(
            key=key, status="FAIL", detail="Gate 3 audit must be a JSON object"
        ), {}

    errors: list[str] = []
    if doc.get("schema_version") != GATE3_AUDIT_SCHEMA_VERSION:
        errors.append(
            f"schema_version must be {GATE3_AUDIT_SCHEMA_VERSION!r}, got {doc.get('schema_version')!r}"
        )
    if doc.get("verdict") != "PASS":
        errors.append(f"verdict must be 'PASS', got {doc.get('verdict')!r}")

    auditor = doc.get("auditor_model")
    generator = doc.get("generator_model")
    aud_canon = _canonical_model_id(auditor) if isinstance(auditor, str) else ""
    gen_canon = _canonical_model_id(generator) if isinstance(generator, str) else ""
    if not isinstance(auditor, str) or not aud_canon:
        errors.append("auditor_model must normalize to a non-empty model id")
    if not isinstance(generator, str) or not gen_canon:
        errors.append("generator_model must normalize to a non-empty model id")
    if aud_canon and gen_canon and aud_canon == gen_canon:
        errors.append(
            f"auditor_model ({auditor!r}) and generator_model ({generator!r}) must be distinct"
        )

    audited_at = doc.get("audited_at")
    dt = parse_rfc3339(audited_at)
    if dt is None:
        errors.append(f"audited_at must be valid RFC3339 UTC, got {audited_at!r}")
    elif dt.utcoffset() != datetime.timedelta(0):
        errors.append(f"audited_at must be UTC (offset 0), got {audited_at!r}")

    missing_ssot_keys = [
        k for k in SSOT_CORE_KEYS if not isinstance(ssot, Mapping) or k not in ssot
    ]
    want_ssot_sha: str | None = None
    if missing_ssot_keys:
        errors.append(f"ssot missing required core keys: {missing_ssot_keys}")
    else:
        want_ssot_sha = compute_ssot_core_sha256(ssot)
        if "ssot_core_sha256" in ssot and ssot["ssot_core_sha256"] != want_ssot_sha:
            errors.append("ssot['ssot_core_sha256'] is stale vs canonical core")

    got_ssot_sha = doc.get("ssot_core_sha256")
    if not isinstance(got_ssot_sha, str) or not _HEX64_RE.fullmatch(got_ssot_sha):
        errors.append("ssot_core_sha256 must be lowercase 64-hex")
    elif want_ssot_sha is not None and got_ssot_sha != want_ssot_sha:
        errors.append(f"ssot_core_sha256 {got_ssot_sha} != expected {want_ssot_sha}")

    got_gcs_sha = doc.get("gcs_receipt_sha256")
    if not isinstance(got_gcs_sha, str) or not _HEX64_RE.fullmatch(got_gcs_sha):
        errors.append("gcs_receipt_sha256 must be lowercase 64-hex")
    elif expected_gcs_receipt_sha256 is None:
        errors.append("--gcs-receipt is required alongside --gate3-audit")
    elif got_gcs_sha != expected_gcs_receipt_sha256:
        errors.append(
            f"gcs_receipt_sha256 {got_gcs_sha} != expected {expected_gcs_receipt_sha256}"
        )

    got_rep_sha = doc.get("report_sha256")
    if not isinstance(got_rep_sha, str) or not _HEX64_RE.fullmatch(got_rep_sha):
        errors.append("report_sha256 must be lowercase 64-hex")
    elif expected_report_sha256 is None:
        errors.append("--report-md is required alongside --gate3-audit")
    elif got_rep_sha != expected_report_sha256:
        errors.append(
            f"report_sha256 {got_rep_sha} != expected {expected_report_sha256}"
        )

    audit_summary = {
        "schema_version": GATE3_AUDIT_SCHEMA_VERSION,
        "verdict": doc["verdict"] if isinstance(doc.get("verdict"), str) else "",
        "auditor_model": auditor if isinstance(auditor, str) else "",
        "generator_model": generator if isinstance(generator, str) else "",
        "audited_at": audited_at if isinstance(audited_at, str) else "",
        "unsigned_self_attested": True,
    }
    if errors:
        return CheckResult(
            key=key, status="FAIL", detail="; ".join(errors[:5])
        ), audit_summary
    return (
        CheckResult(
            key=key,
            status="PASS",
            detail=(
                f"verified unsigned cross-model Gate 3 audit ({auditor} vs {generator})"
            ),
        ),
        audit_summary,
    )


def read_report_markdown(path: Path) -> tuple[str, str]:
    """Read report Markdown safely and return (text, raw_sha256_hex)."""
    _, digest, _ = hash_file_digests(path, label=path.name)
    try:
        with open_regular_rb(path, label=path.name) as fh:
            raw = fh.read()
    except (InputFormatError, NonRegularFileError):
        raise
    except OSError as exc:
        raise InputFormatError(f"{path.name}: cannot read: {exc}") from exc
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise InputParseError(f"{path.name}: invalid UTF-8: {exc}") from exc
    return text, digest
