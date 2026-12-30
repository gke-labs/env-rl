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

"""Benchmark task converters, evaluation adapters, and sandbox provider interfaces."""

from . import r2egym, sandbox_provider
from .base import BenchmarkAdapter, EvalResult
from .sandbox_provider import (
    CleanGradeTransition,
    ContainerSpec,
    Sandbox,
    SandboxProvider,
    SandboxSpec,
    SubstrateSandbox,
    SubstrateSandboxProvider,
    WarmupController,
    release_rollout_before_grade,
)
from .swebench import EvalSetupError, SweBenchAdapter

__all__ = [
    "BenchmarkAdapter",
    "CleanGradeTransition",
    "ContainerSpec",
    "EvalResult",
    "EvalSetupError",
    "Sandbox",
    "SandboxProvider",
    "SandboxSpec",
    "SubstrateSandbox",
    "SubstrateSandboxProvider",
    "SweBenchAdapter",
    "WarmupController",
    "r2egym",
    "release_rollout_before_grade",
    "sandbox_provider",
]
