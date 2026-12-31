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

"""Safe I/O, strict JSON/JSONL parsing, RFC3339Nano checks, and v1 schema reuse."""

from __future__ import annotations

import base64
import dataclasses
import datetime
import errno
import hashlib
import importlib.util
import json
import math
import os
import re
import stat
from collections.abc import Iterator
from pathlib import Path
from typing import Any

HASH_CHUNK_BYTES = 1024 * 1024  # 1 MiB bounded-chunk reads

# Strict ASCII RFC 3339 / RFC 3339Nano date-time (1..9 fractional digits, Python 3.10..3.13).
_RFC3339_RE = re.compile(
    r"\A(?P<date>\d{4}-\d{2}-\d{2})T"
    r"(?P<time>\d{2}:\d{2}:\d{2})"
    r"(?:\.(?P<frac>\d{1,9}))?"
    r"(?P<tz>[Zz]|[+-]\d{2}:\d{2})\Z",
    re.ASCII,
)
_EPOCH_UTC = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)

_REPO_ROOT = Path(__file__).resolve().parents[2]
_VALIDATE_SCHEMA_PATH = (
    _REPO_ROOT / "internal" / "benchmarking" / "schema" / "validate_schema.py"
)
_SCHEMA_V1_DIR = _REPO_ROOT / "internal" / "benchmarking" / "schema" / "v1"

_SCHEMA_MOD: Any | None = None
_LOADED_SCHEMAS: dict[str, dict[str, Any]] = {}


@dataclasses.dataclass(frozen=True)
class CheckResult:
    """Single deterministic verification check outcome."""

    key: str
    status: str  # PASS | FAIL | INCONCLUSIVE | BLOCKED | SKIPPED
    detail: str
    metrics: dict[str, Any] = dataclasses.field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "key": self.key,
            "status": self.status,
            "detail": self.detail,
            "metrics": self.metrics,
        }


class InputFormatError(ValueError):
    """Raised on CLI argument/path errors, missing CLI files, or unreadable files/OSError (exit 2)."""


class InputParseError(InputFormatError):
    """Raised on invalid UTF-8, malformed JSON, duplicate keys, or non-finite JSON tokens (exit 2)."""


class NonRegularFileError(ValueError):
    """Raised when a symlink, FIFO, directory, or device appears where a regular file is expected (exit 1)."""


class JsonlStreamError(ValueError):
    """Raised on TB-4 JSONL stream framing/regular-file errors (check FAIL, exit 1)."""


def reject_nul_path(path: Path | str, *, label: str = "path") -> Path:
    """Reject NUL bytes in path arguments with InputFormatError (exit 2)."""
    s = str(path)
    if "\x00" in s:
        raise InputFormatError(f"{label}: NUL byte is not allowed in path")
    return Path(path)


def is_strict_int(val: Any) -> bool:
    """Return True iff val is an int and not a bool."""
    return isinstance(val, int) and not isinstance(val, bool)


def is_finite_number(val: Any) -> bool:
    """Return True iff val is a finite non-bool int or float."""
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        return False
    try:
        return math.isfinite(float(val))
    except OverflowError:
        return False


def round6(val: float) -> float:
    """Round finite float to 6 decimal places for deterministic SSOT output (normalizing -0.0)."""
    if not is_finite_number(val):
        raise ValueError(f"non-finite numeric value: {val!r}")
    res = round(float(val), 6)
    return 0.0 if res == 0.0 else res


def canonical_json_bytes(obj: Any) -> bytes:
    """Serialize obj to canonical ASCII JSON bytes (sorted keys, compact, no NaN)."""
    return json.dumps(
        obj,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("utf-8")


def parse_rfc3339_ns(val: Any) -> int | None:
    """Parse strict ASCII RFC 3339 / RFC 3339Nano timestamp to exact integer UTC nanoseconds."""
    if not isinstance(val, str):
        return None
    m = _RFC3339_RE.fullmatch(val)
    if m is None:
        return None
    frac = m.group("frac")
    ns = int(frac.ljust(9, "0")) if frac is not None else 0
    tz = m.group("tz")
    tz_norm = "+00:00" if tz in ("Z", "z") else tz
    tz_h = int(tz_norm[1:3])
    tz_m = int(tz_norm[4:6])
    if tz_h > 23 or tz_m > 59:
        return None
    iso = f"{m.group('date')}T{m.group('time')}{tz_norm}"
    try:
        dt = datetime.datetime.fromisoformat(iso)
    except ValueError:
        return None
    naive = dt.replace(tzinfo=None)
    offset = dt.utcoffset() or datetime.timedelta(0)
    delta = (naive - _EPOCH_UTC.replace(tzinfo=None)) - offset
    whole_seconds = delta.days * 86400 + delta.seconds
    return whole_seconds * 1_000_000_000 + ns


def parse_rfc3339(val: Any) -> datetime.datetime | None:
    """Parse strict ASCII RFC 3339 / RFC 3339Nano timestamp across Python 3.10..3.13."""
    if not isinstance(val, str):
        return None
    m = _RFC3339_RE.fullmatch(val)
    if m is None:
        return None
    frac = m.group("frac")
    frac_6 = f".{frac[:6].ljust(6, '0')}" if frac is not None else ""
    tz = m.group("tz")
    tz_norm = "+00:00" if tz in ("Z", "z") else tz
    # Reject invalid timezone hour/minute offsets (>23:59).
    tz_h = int(tz_norm[1:3])
    tz_m = int(tz_norm[4:6])
    if tz_h > 23 or tz_m > 59:
        return None
    iso = f"{m.group('date')}T{m.group('time')}{frac_6}{tz_norm}"
    try:
        return datetime.datetime.fromisoformat(iso)
    except ValueError:
        return None


def is_rfc3339(val: Any) -> bool:
    """Return True iff val is a valid ASCII RFC 3339 / RFC 3339Nano timestamp."""
    return parse_rfc3339_ns(val) is not None


def _reject_constant(token: str) -> Any:
    raise InputParseError(f"non-standard JSON constant not allowed: {token!r}")


def _parse_finite_float(token: str) -> float:
    val = float(token)
    if not math.isfinite(val):
        raise InputParseError(f"non-finite JSON float not allowed: {token!r}")
    return val


def _no_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, value in pairs:
        if key in out:
            raise InputParseError(f"duplicate JSON object key: {key!r}")
        out[key] = value
    return out


def strict_json_loads(raw: str, *, source: str = "<string>") -> Any:
    """Parse JSON strictly: reject NaN/Infinity/overflowing floats and duplicate object keys."""
    try:
        return json.loads(
            raw,
            parse_constant=_reject_constant,
            parse_float=_parse_finite_float,
            object_pairs_hook=_no_duplicate_keys,
        )
    except InputParseError as exc:
        raise InputParseError(f"{source}: {exc}") from exc
    except (json.JSONDecodeError, ValueError, RecursionError) as exc:
        raise InputParseError(f"{source}: invalid JSON: {exc}") from exc


def ensure_regular_file(
    path: Path, *, allow_symlink: bool = False, label: str | None = None
) -> os.stat_result:
    """Verify path exists and is a regular file (never a FIFO, dir, device, or unexpected symlink)."""
    reject_nul_path(path, label=label or str(path))
    src = label or str(path)
    try:
        st = os.lstat(path)
    except OSError as exc:
        raise InputFormatError(f"{src}: cannot stat: {exc}") from exc
    if stat.S_ISLNK(st.st_mode):
        if not allow_symlink:
            raise NonRegularFileError(f"{src}: symlink is not allowed")
        try:
            st = os.stat(path)
        except OSError as exc:
            raise NonRegularFileError(
                f"{src}: broken or unreadable symlink: {exc}"
            ) from exc
    if not stat.S_ISREG(st.st_mode):
        raise NonRegularFileError(f"{src}: expected regular file")
    return st


def open_regular_rb(
    path: Path, *, allow_symlink: bool = False, label: str | None = None
) -> Any:
    """Open a regular file read-only without blocking on FIFOs."""
    src = label or str(path)
    ensure_regular_file(path, allow_symlink=allow_symlink, label=src)
    flags = os.O_RDONLY | getattr(os, "O_NONBLOCK", 0)
    if not allow_symlink:
        flags |= getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, flags)
    except OSError as exc:
        if exc.errno == errno.ELOOP and not allow_symlink:
            raise NonRegularFileError(f"{src}: symlink is not allowed") from exc
        raise InputFormatError(f"{src}: cannot open: {exc}") from exc
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise NonRegularFileError(f"{src}: expected regular file")
        return os.fdopen(fd, "rb")
    except Exception:
        try:
            os.close(fd)
        except OSError:
            pass
        raise


def load_json_file(
    path: Path,
    *,
    allow_symlink: bool = False,
    label: str | None = None,
) -> Any:
    """Read and strictly parse a regular JSON file."""
    src = label or str(path)
    try:
        with open_regular_rb(path, allow_symlink=allow_symlink, label=src) as fh:
            raw_bytes = fh.read()
    except (InputFormatError, NonRegularFileError):
        raise
    except OSError as exc:
        raise InputFormatError(f"{src}: cannot read: {exc}") from exc
    try:
        text = raw_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise InputParseError(f"{src}: invalid UTF-8: {exc}") from exc
    return strict_json_loads(text, source=src)


def iter_jsonl(
    path: Path,
    *,
    allow_symlink: bool = False,
    label: str | None = None,
    require_trailing_newline: bool = True,
) -> Iterator[tuple[int, dict[str, Any]]]:
    """Stream JSONL objects line-by-line splitting only on b'\\n' (preserves U+0085)."""
    src = label or str(path)
    try:
        fh = open_regular_rb(path, allow_symlink=allow_symlink, label=src)
    except NonRegularFileError as exc:
        raise JsonlStreamError(str(exc)) from exc
    except InputFormatError:
        raise
    except OSError as exc:
        raise InputFormatError(f"{src}: cannot open: {exc}") from exc

    with fh:
        line_no = 0
        saw_any_bytes = False
        while True:
            try:
                raw_line = fh.readline()
            except OSError as exc:
                raise InputFormatError(f"{src}: cannot read: {exc}") from exc
            if not raw_line:
                break
            saw_any_bytes = True
            line_no += 1
            if require_trailing_newline and not raw_line.endswith(b"\n"):
                raise JsonlStreamError(
                    f"{src}:{line_no}: truncated JSONL line (missing trailing newline)"
                )
            stripped_bytes = raw_line.rstrip(b"\r\n")
            if not stripped_bytes.strip():
                continue
            try:
                line_text = stripped_bytes.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise InputParseError(f"{src}:{line_no}: invalid UTF-8: {exc}") from exc
            obj = strict_json_loads(line_text, source=f"{src}:{line_no}")
            if not isinstance(obj, dict):
                raise JsonlStreamError(
                    f"{src}:{line_no}: expected JSON object, got {type(obj).__name__}"
                )
            yield line_no, obj
        if not saw_any_bytes:
            return


def hash_file_digests(
    path: Path, *, allow_symlink: bool = False, label: str | None = None
) -> tuple[int, str, str]:
    """Stream file in 1 MiB chunks; return (size_bytes, sha256_hex, md5_base64)."""
    src = label or str(path)
    sha = hashlib.sha256()
    md5 = hashlib.md5(usedforsecurity=False)
    total = 0
    try:
        with open_regular_rb(path, allow_symlink=allow_symlink, label=src) as fh:
            while True:
                chunk = fh.read(HASH_CHUNK_BYTES)
                if not chunk:
                    break
                total += len(chunk)
                sha.update(chunk)
                md5.update(chunk)
    except (InputFormatError, NonRegularFileError):
        raise
    except OSError as exc:
        raise InputFormatError(f"{src}: cannot read: {exc}") from exc
    return total, sha.hexdigest(), base64.b64encode(md5.digest()).decode("ascii")


def sha256_file(
    path: Path, *, allow_symlink: bool = False, label: str | None = None
) -> str:
    """Return lowercase 64-hex SHA-256 of a regular file using 1 MiB chunks."""
    _, digest, _ = hash_file_digests(path, allow_symlink=allow_symlink, label=label)
    return digest


def _get_schema_module() -> Any:
    """Load internal/benchmarking/schema/validate_schema.py via importlib."""
    global _SCHEMA_MOD
    if _SCHEMA_MOD is None:
        spec = importlib.util.spec_from_file_location(
            "_ate_bench_validate_schema", _VALIDATE_SCHEMA_PATH
        )
        if spec is None or spec.loader is None:
            raise RuntimeError(
                f"cannot load schema validator at {_VALIDATE_SCHEMA_PATH}"
            )
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        # Disable optional jsonschema so FormatChecker cannot skip date-time or accept float-as-int.
        mod._jsonschema_mod = None
        # Ensure strict ASCII RFC3339Nano (1..9 fractional digits) works on Python 3.10..3.13.
        mod._is_valid_date_time = is_rfc3339
        _SCHEMA_MOD = mod
    return _SCHEMA_MOD


def validate_v1_schema(instance: Any, schema_name: str) -> None:
    """Validate instance against internal/benchmarking/schema/v1/<schema_name>."""
    mod = _get_schema_module()
    if schema_name not in _LOADED_SCHEMAS:
        filename = mod.SCHEMA_MAP.get(schema_name)
        if filename is None:
            raise KeyError(f"unknown v1 schema name: {schema_name!r}")
        schema_path = str(_SCHEMA_V1_DIR / filename)
        schema = mod.load_schema(schema_path, _SCHEMA_V1_DIR)
        # event.go:124 allows source="cold_start" alongside the schema enum; keep parity.
        if schema_name == "event":
            props = schema.get("properties", {})
            src_prop = props.get("source")
            if isinstance(src_prop, dict) and isinstance(src_prop.get("enum"), list):
                if "cold_start" not in src_prop["enum"]:
                    src_prop = dict(src_prop)
                    src_prop["enum"] = list(src_prop["enum"]) + ["cold_start"]
                    schema = dict(schema)
                    schema["properties"] = dict(props)
                    schema["properties"]["source"] = src_prop
        _LOADED_SCHEMAS[schema_name] = schema
    mod.validate_instance(instance, _LOADED_SCHEMAS[schema_name])


def check_folder_name(folder: str) -> tuple[bool, str | None]:
    """Python mirror of internal/benchmarking/schema/folder.go:CheckFolderName."""
    if not isinstance(folder, str):
        return False, "folder name must be a string"
    m = re.fullmatch(
        r"\A(\d{4}-\d{2}-\d{2})_[a-zA-Z0-9.-]+_[a-zA-Z0-9.-]+_[a-zA-Z0-9.-]+(_traced)?\Z",
        folder,
        flags=re.ASCII,
    )
    if m is None:
        return (
            False,
            f"invalid benchmark folder name {folder!r}: must match "
            "<YYYY-MM-DD>_<model-family>-<size>_<dataset>_<nickname>[_traced]",
        )
    date_part = m.group(1)
    try:
        datetime.datetime.strptime(date_part, "%Y-%m-%d")
    except ValueError as exc:
        return (
            False,
            f"invalid date prefix {date_part!r} in folder name {folder!r}: {exc}",
        )
    return folder.endswith("_traced"), None


def relative_label(path: Path, root: Path) -> str:
    """Return a deterministic bundle-relative POSIX label when path is inside root."""
    try:
        return path.resolve().relative_to(root.resolve()).as_posix()
    except ValueError:
        return path.name
