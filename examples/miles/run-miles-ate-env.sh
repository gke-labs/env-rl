#!/usr/bin/env bash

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

# Runs Miles in-process Harbor against Agent Substrate (ate-env).
#
#   run-miles-ate-env.sh smoke [sandbox_smoke flags...]
#   run-miles-ate-env.sh train [examples/experimental/harbor/run.py flags...]
#
# Environment:
#   MILES_DIR                      path to a radixark/miles checkout (required)
#   SUBSTRATE_ENV_API              ate-env-api endpoint (required)
#   SUBSTRATE_ENV_AUTH_TOKEN_FILE  token file path (default: ~/.config/ate-env/token)
#   HARBOR_ENV_KWARGS              JSON kwargs for AteEnvEnvironment
#                                  (default: '{"build":"none"}')
#   HARBOR_ATE_ENV_WARM            set to 1 to run ate_env_harbor.warm in preflight
set -o errexit -o nounset -o pipefail

: "${MILES_DIR:?set MILES_DIR to your radixark/miles checkout}"
: "${SUBSTRATE_ENV_API:?set SUBSTRATE_ENV_API to the ate-env-api endpoint, e.g. 127.0.0.1:7777}"

export HARBOR_ENV_TYPE="${HARBOR_ENV_TYPE:-ate-env}"
default_env_kwargs='{"build":"none"}'
export HARBOR_ENV_KWARGS="${HARBOR_ENV_KWARGS:-${default_env_kwargs}}"

mode="${1:-}"
if [[ -z "${mode}" ]]; then
  echo "usage: $0 <smoke|train> [args...]" >&2
  exit 2
fi
shift

case "${mode}" in
  smoke)
    exec "${PYTHON:-python3}" "${MILES_DIR}/scripts/sandbox_smoke/run.py" \
      --connector harbor \
      --backend "${HARBOR_ENV_TYPE}" \
      "$@"
    ;;
  train)
    exec "${PYTHON:-python3}" "${MILES_DIR}/examples/experimental/harbor/run.py" \
      --harbor-env-type "${HARBOR_ENV_TYPE}" \
      "$@"
    ;;
  *)
    echo "unknown mode '${mode}': expected 'smoke' or 'train'" >&2
    exit 2
    ;;
esac
