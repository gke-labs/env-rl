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

"""Timeout validation and warning helpers for ``Sandbox`` and ``AsyncSandbox``.

Group T of docs/plans/e2b-runtime-support/acceptance-criteria.md (E2B-51 to
E2B-64, E2B-83). Validation runs before any RPC so bad values fail eagerly and
consistently on every server, with or without the time to live.
"""

from __future__ import annotations

import dataclasses
import sys
import warnings
from typing import Any

from e2b import InvalidArgumentException

from ._settings import DOC
from ._surface import TimeoutNotEnforcedWarning

# Largest value that E2B's API takes (int32 seconds, E2B-62).
MAX_TIMEOUT_S = 2_147_483_647
# Auto-resume floor and connect() default extend target (E2B-58, E2B-59).
AUTO_RESUME_FLOOR_S = 300


@dataclasses.dataclass(frozen=True)
class CallerLocation:
    """Caller frame details captured synchronously for ``warnings.warn_explicit``."""

    filename: str
    lineno: int
    module: str
    registry: dict[Any, Any] | None


UNKNOWN_CALLER = CallerLocation("<unknown>", 0, "", None)


def validate_timeout(value: Any, *, allow_none: bool, what: str) -> int | None:
    """Validates a ``timeout`` argument against E2B-62 before any RPC."""
    if value is None:
        if allow_none:
            return None
        raise InvalidArgumentException(
            f"{what}: timeout must be an int between 1 and {MAX_TIMEOUT_S}, got None; see {DOC}"
        )
    if isinstance(value, bool) or not isinstance(value, int):
        raise InvalidArgumentException(
            f"{what}: timeout must be an int between 1 and {MAX_TIMEOUT_S}, "
            f"got {type(value).__name__}; see {DOC}"
        )
    if value <= 0 or value > MAX_TIMEOUT_S:
        raise InvalidArgumentException(
            f"{what}: timeout={value} is out of range (want 1..{MAX_TIMEOUT_S}); see {DOC}"
        )
    return value


def caller_location() -> CallerLocation:
    """Returns frame details of the first frame outside ``ate_env_e2b``.

    Captured on the caller's thread before awaiting so warnings emitted after
    ``GetServerInfo`` still point at the caller's line, match module-scoped
    filters, and share the caller's warning registry in ``Sandbox`` (which runs
    coroutines on a background thread) and inside ``asyncio.gather``.
    """
    try:
        frame = sys._getframe(1)
    except ValueError:
        return UNKNOWN_CALLER
    while frame is not None:
        raw_mod = frame.f_globals.get("__name__")
        mod = raw_mod if isinstance(raw_mod, str) else ""
        if mod != "ate_env_e2b" and not mod.startswith("ate_env_e2b."):
            registry = frame.f_globals.setdefault("__warningregistry__", {})
            return CallerLocation(frame.f_code.co_filename, frame.f_lineno, mod, registry)
        frame = frame.f_back
    return UNKNOWN_CALLER


def warn_timeout(timeout: int, caller: CallerLocation) -> None:
    """Emits ``TimeoutNotEnforcedWarning`` at ``caller`` (E2B-63)."""
    warnings.warn_explicit(
        f"timeout={timeout} is not enforced on ate-env: the server does not list "
        f"'time_to_live', so the environment runs until kill() or the end of the "
        f"`with` block; see {DOC}",
        TimeoutNotEnforcedWarning,
        filename=caller.filename,
        lineno=caller.lineno,
        module=caller.module or None,
        registry=caller.registry,
    )
