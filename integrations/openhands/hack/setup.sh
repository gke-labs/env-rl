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

# Builds (optional) the OpenHands runtime layer and registers (or prints) the
# oh-agent-server base ActorTemplate on Agent Substrate.
#
# Decision D-5 leaves integrations/openhands/layer unpublished, so this script
# wraps the two manual steps in ../README.md (sections 2 and 3) into one
# supported command without moving OpenHands-specific flags into cmd/ate-env.
#
# Run `setup.sh --help` for usage.
set -o errexit -o nounset -o pipefail
umask 077

DEFAULT_TEMPLATE="oh-agent-server"
DEFAULT_CPU="2"
DEFAULT_MEMORY="4Gi"
DEFAULT_PORT="8000"
DEFAULT_PLATFORM="linux/amd64,linux/arm64"
DEFAULT_MOUNT_PATH="/opt/oh"
# debian:bookworm-slim: glibc 2.36, /bin/sh and bash (matches ../README.md).
DEFAULT_ROOTFS_IMAGE="docker.io/library/debian@sha256:7ff6ba31527b9e336162fa061746c366c4b2032f4d2cff2078bea43f78efe3f8"
PLACEHOLDER_DIGEST="sha256:0000000000000000000000000000000000000000000000000000000000000000"

HERE="$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
LAYER_DIR="${HERE}/../layer"

ATE_ENV="${ATE_ENV:-ate-env}"
KUBECTL_ATE="${KUBECTL_ATE:-kubectl-ate}"
DOCKER="${DOCKER:-docker}"
PYTHON="${PYTHON:-python3}"

meta=""
cleanup() {
  if [[ -n "${meta}" ]]; then
    rm -f "${meta}"
  fi
}
trap cleanup EXIT

usage() {
  cat <<'EOF'
Usage:
  setup.sh (--layer-repo <repo> | --layer-image <repo>@sha256:<digest>)
           [options] [--] [ate-env manifest template flags...]

Build (with --layer-repo) the OpenHands runtime layer and register the
oh-agent-server base ActorTemplate with kubectl-ate.

Layer source (pick one):
  --layer-repo <repo>         Build integrations/openhands/layer, tag it with
                              the pinned openhands-agent-server version from
                              layer/requirements.in, push it, and pin its digest.
                              Pass a repository without a tag or digest
                              (registry host ports such as localhost:5000/repo
                              are allowed).
  --layer-image <ref>         Reuse an existing digest-pinned layer image
                              (<repo>@sha256:<64 lowercase hex>) and skip
                              docker buildx.
  --platform <list>           Comma-separated target platforms when building
                              with --layer-repo: linux/amd64, linux/arm64, or
                              both (default: linux/amd64,linux/arm64).

Template and output options:
  --port <port>               Agent-server listen port inside the actor
                              (default: 8000; port 80 is reserved for the guest).
  --session-key-file <path>   File holding the agent-server session key
                              (OH_SESSION_API_KEYS_0). Overrides OH_SESSION_KEY.
                              Surrounding whitespace is trimmed; NUL bytes and
                              embedded newlines are rejected.
  --print-manifest            Print only the ActorTemplate YAML to stdout
                              instead of running kubectl-ate (still builds and
                              pushes when --layer-repo is set; build and status
                              output go to stderr).
  -h, --help                  Show this help and exit.

Session key:
  Provide a non-empty key via --session-key-file or the OH_SESSION_KEY
  environment variable (for example: OH_SESSION_KEY="$(openssl rand -hex 32)").
  OH_SESSION_KEY is unset before running child processes, and the key is
  forwarded only via `ate-env manifest template --sidecar-env`.
  Note: `ate-env manifest template` still accepts the key as a CLI argument, so
  it appears in that child process's argv briefly during rendering.

Pass-through flags:
  Put all setup.sh options before `--` or the first unrecognized flag. Every
  remaining argument is passed verbatim to `ate-env manifest template` after the
  OpenHands defaults (--template oh-agent-server, --cpu 2, --memory 4Gi, pinned
  debian:bookworm-slim --rootfs-image, --layer oh=<ref>=/opt/oh, --sidecar,
  --sidecar-readyz, and --sidecar-env OH_SESSION_API_KEYS_0=...). Single-value
  flags (such as --guest-image, --template, --atespace, --cpu, --memory,
  --workerpool, or --rootfs-image) override the defaults; repeatable flags (such
  as --env or an extra --layer) append. Source builds of ate-env require
  --guest-image.

Environment overrides for binaries:
  ATE_ENV      ate-env binary (default: ate-env)
  KUBECTL_ATE  kubectl-ate binary (default: kubectl-ate)
  DOCKER       docker binary, used only with --layer-repo (default: docker)
  PYTHON       python3 binary, used only with --layer-repo (default: python3)
EOF
}

die_usage() {
  echo "$0: $*" >&2
  exit 2
}

trim() {
  local s="$1"
  s="${s#"${s%%[![:space:]]*}"}"
  s="${s%"${s##*[![:space:]]}"}"
  printf '%s' "${s}"
}

require_cmd() {
  local bin="$1" why="$2"
  if ! command -v "${bin}" >/dev/null 2>&1; then
    if [[ "${bin}" == */* ]]; then
      echo "$0: ${bin} not found or not executable (${why})" >&2
    else
      echo "$0: ${bin} not found on PATH (${why})" >&2
    fi
    exit 1
  fi
}

require_value() {
  local flag="$1" argc="$2"
  if [[ "${argc}" -lt 2 ]]; then
    die_usage "${flag} requires a value"
  fi
}

require_once() {
  local flag="$1" already_set="$2"
  if [[ "${already_set}" -eq 1 ]]; then
    die_usage "${flag} may only be specified once"
  fi
}

validate_repo_path() {
  local flag="$1" repo="$2"
  if [[ -z "${repo}" || "${repo}" == -* || "${repo}" =~ [[:space:]=@] || "${repo}" == /* || "${repo}" == */ || "${repo}" == *//* ]]; then
    die_usage "${flag} '${repo}': want a repository name without leading '-', whitespace, '=', '@', or empty path segments"
  fi
}

validate_platform() {
  local p="$1"
  if [[ -z "${p}" || "${p}" == *$'\n'* || "${p}" == *$'\r'* || "${p}" == ,* || "${p}" == *, || "${p}" == *,,* ]]; then
    die_usage "--platform '${p}': want comma-separated values from linux/amd64, linux/arm64"
  fi
  local parts=()
  IFS=',' read -r -a parts <<<"${p}"
  local seen=" "
  local item
  for item in ${parts[@]+"${parts[@]}"}; do
    case "${item}" in
      linux/amd64 | linux/arm64) ;;
      *)
        die_usage "--platform '${item}': supported values are linux/amd64 and linux/arm64"
        ;;
    esac
    if [[ "${seen}" == *" ${item} "* ]]; then
      die_usage "--platform lists '${item}' more than once"
    fi
    seen+="${item} "
  done
}

validate_port() {
  local p="$1"
  if [[ ! "${p}" =~ ^[1-9][0-9]*$ ]]; then
    die_usage "--port '${p}': want a base-10 integer from 1 to 65535 without leading zeros"
  fi
  if [[ ${#p} -gt 5 ]] || (( 10#${p} > 65535 )); then
    die_usage "--port '${p}': must be 65535 or less"
  fi
  if (( 10#${p} == 80 )); then
    die_usage "--port 80 is reserved for ate-env-guest"
  fi
}

read_layer_version() {
  local req_file="$1"
  local line version=""
  while IFS= read -r line || [[ -n "${line}" ]]; do
    line="${line#"${line%%[![:space:]]*}"}"
    line="${line%"${line##*[![:space:]]}"}"
    if [[ "${line}" =~ ^openhands-agent-server==([0-9][0-9A-Za-z._-]*)$ ]]; then
      version="${BASH_REMATCH[1]}"
      break
    fi
  done <"${req_file}"
  if [[ -z "${version}" ]]; then
    echo "$0: cannot find openhands-agent-server==<version> in ${req_file}" >&2
    exit 1
  fi
  printf '%s' "${version}"
}

layer_repo=""
layer_repo_set=0
layer_image=""
layer_image_set=0
platform="${DEFAULT_PLATFORM}"
platform_set=0
port="${DEFAULT_PORT}"
port_set=0
session_key_file=""
session_key_file_set=0
print_manifest=0
extra_args=()

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h | --help)
      usage
      exit 0
      ;;
    --layer-repo)
      require_once "--layer-repo" "${layer_repo_set}"
      require_value "$1" "$#"
      layer_repo="$2"
      layer_repo_set=1
      shift 2
      ;;
    --layer-repo=*)
      require_once "--layer-repo" "${layer_repo_set}"
      layer_repo="${1#*=}"
      layer_repo_set=1
      shift
      ;;
    --layer-image)
      require_once "--layer-image" "${layer_image_set}"
      require_value "$1" "$#"
      layer_image="$2"
      layer_image_set=1
      shift 2
      ;;
    --layer-image=*)
      require_once "--layer-image" "${layer_image_set}"
      layer_image="${1#*=}"
      layer_image_set=1
      shift
      ;;
    --platform)
      require_once "--platform" "${platform_set}"
      require_value "$1" "$#"
      platform="$2"
      platform_set=1
      shift 2
      ;;
    --platform=*)
      require_once "--platform" "${platform_set}"
      platform="${1#*=}"
      platform_set=1
      shift
      ;;
    --port)
      require_once "--port" "${port_set}"
      require_value "$1" "$#"
      port="$2"
      port_set=1
      shift 2
      ;;
    --port=*)
      require_once "--port" "${port_set}"
      port="${1#*=}"
      port_set=1
      shift
      ;;
    --session-key-file)
      require_once "--session-key-file" "${session_key_file_set}"
      require_value "$1" "$#"
      session_key_file="$2"
      session_key_file_set=1
      shift 2
      ;;
    --session-key-file=*)
      require_once "--session-key-file" "${session_key_file_set}"
      session_key_file="${1#*=}"
      session_key_file_set=1
      shift
      ;;
    --session-key | --session-key=*)
      die_usage "use OH_SESSION_KEY or --session-key-file instead of passing the key as a flag"
      ;;
    --print-manifest)
      print_manifest=1
      shift
      ;;
    --)
      shift
      while [[ $# -gt 0 ]]; do
        extra_args+=("$1")
        shift
      done
      ;;
    *)
      # Stop parsing setup.sh options at the first unrecognized argument so a
      # pass-through flag's value is never misinterpreted as a setup.sh option.
      while [[ $# -gt 0 ]]; do
        extra_args+=("$1")
        shift
      done
      ;;
  esac
done

# Guard pass-through flags before reading secrets or running builds:
# - Reject --help and -h (including pflag short forms such as -h=true and -hh)
#   so Cobra does not exit 0 on preflight and push an image or pipe usage text
#   to kubectl-ate.
# - Reject an explicit empty or trailing bare --rootfs-image because the
#   OpenHands layer needs glibc in the base template's golden actor.
prev_arg=""
for arg in ${extra_args[@]+"${extra_args[@]}"}; do
  if [[ "${prev_arg}" == "--rootfs-image" ]]; then
    trimmed_rootfs="$(trim "${arg}")"
    if [[ -z "${trimmed_rootfs}" ]]; then
      die_usage "--rootfs-image must not be empty; omit it for the default glibc image"
    fi
    prev_arg=""
    continue
  fi
  case "${arg}" in
    --)
      break
      ;;
    -h* | --help | --help=*)
      die_usage "run '${ATE_ENV} manifest template --help' for pass-through flags"
      ;;
    --rootfs-image)
      prev_arg="--rootfs-image"
      ;;
    --rootfs-image=*)
      trimmed_rootfs="$(trim "${arg#*=}")"
      if [[ -z "${trimmed_rootfs}" ]]; then
        die_usage "--rootfs-image must not be empty; omit it for the default glibc image"
      fi
      ;;
  esac
done
if [[ -n "${prev_arg}" ]]; then
  die_usage "--rootfs-image requires a value"
fi

if [[ "${layer_repo_set}" -eq 1 && "${layer_image_set}" -eq 1 ]]; then
  die_usage "--layer-repo and --layer-image cannot be used together"
fi
if [[ "${layer_repo_set}" -eq 0 && "${layer_image_set}" -eq 0 ]]; then
  die_usage "set either --layer-repo (to build and push) or --layer-image (to reuse a digest-pinned image)"
fi

if [[ "${layer_repo_set}" -eq 1 ]]; then
  validate_repo_path "--layer-repo" "${layer_repo}"
  repo_tail="${layer_repo##*/}"
  if [[ "${repo_tail}" == *:* ]]; then
    die_usage "--layer-repo '${layer_repo}': omit the tag; setup.sh tags the image with the version from layer/requirements.in"
  fi
  if [[ "${platform_set}" -eq 1 ]]; then
    validate_platform "${platform}"
  fi
else
  if [[ "${platform_set}" -eq 1 ]]; then
    die_usage "--platform applies only when building with --layer-repo"
  fi
  if [[ ! "${layer_image}" =~ ^[^@]+@sha256:[0-9a-f]{64}$ ]]; then
    die_usage "--layer-image must be digest-pinned as <repo>@sha256:<64 lowercase hex>"
  fi
  validate_repo_path "--layer-image" "${layer_image%%@*}"
fi

if [[ "${port_set}" -eq 1 ]]; then
  validate_port "${port}"
fi

# Clear any inherited export attribute on raw_key/session_key before assigning,
# and unset OH_SESSION_KEY after reading so no child process inherits the key
# in its environment.
unset raw_key session_key
raw_key=""
if [[ "${session_key_file_set}" -eq 1 ]]; then
  if [[ -z "${session_key_file}" ]]; then
    die_usage "--session-key-file must not be empty"
  fi
  if [[ -d "${session_key_file}" || ! -r "${session_key_file}" ]]; then
    echo "$0: --session-key-file '${session_key_file}': cannot read file" >&2
    exit 1
  fi
  if ! exec 3<"${session_key_file}"; then
    echo "$0: --session-key-file '${session_key_file}': failed to open file" >&2
    exit 1
  fi
  if IFS= read -r -d '' -u 3 raw_key; then
    exec 3<&-
    unset raw_key OH_SESSION_KEY
    die_usage "session key must not contain NUL bytes"
  fi
  exec 3<&-
else
  raw_key="${OH_SESSION_KEY:-}"
fi

session_key="$(trim "${raw_key}")"
unset raw_key OH_SESSION_KEY
if [[ -z "${session_key}" ]]; then
  die_usage "session key is required and must not be empty; set OH_SESSION_KEY or pass --session-key-file"
fi
if [[ "${session_key}" == *$'\n'* || "${session_key}" == *$'\r'* ]]; then
  die_usage "session key must not contain newlines"
fi

require_cmd "${ATE_ENV}" "required to render the ActorTemplate"
if [[ "${print_manifest}" -eq 0 ]]; then
  require_cmd "${KUBECTL_ATE}" "required to register the ActorTemplate; pass --print-manifest to print YAML instead"
fi

render_template() {
  local img="$1"
  local key="$2"
  "${ATE_ENV}" manifest template \
    --template "${DEFAULT_TEMPLATE}" \
    --cpu "${DEFAULT_CPU}" \
    --memory "${DEFAULT_MEMORY}" \
    --rootfs-image "${DEFAULT_ROOTFS_IMAGE}" \
    --layer "oh=${img}=${DEFAULT_MOUNT_PATH}" \
    --sidecar "${DEFAULT_MOUNT_PATH}/python/bin/python3 -m openhands.agent_server --host 0.0.0.0 --port ${port}" \
    --sidecar-readyz "http://127.0.0.1:${port}/health" \
    --sidecar-env "OH_SESSION_API_KEYS_0=${key}" \
    ${extra_args[@]+"${extra_args[@]}"}
}

if [[ "${layer_repo_set}" -eq 1 ]]; then
  require_cmd "${DOCKER}" "required with --layer-repo to run docker buildx build"
  require_cmd "${PYTHON}" "required with --layer-repo to read docker buildx metadata"
  if [[ ! -f "${LAYER_DIR}/Dockerfile" || ! -f "${LAYER_DIR}/requirements.in" ]]; then
    echo "$0: layer context missing at ${LAYER_DIR} (expected Dockerfile and requirements.in)" >&2
    exit 1
  fi
  layer_version="$(read_layer_version "${LAYER_DIR}/requirements.in")"
  layer_tag="${layer_repo}:${layer_version}"

  # Validate pass-through flags with ate-env before running a potentially slow
  # Docker build. A placeholder key keeps the real secret out of argv until
  # the build succeeds.
  if ! preflight_out="$(render_template "${layer_repo}@${PLACEHOLDER_DIGEST}" "preflight-placeholder")"; then
    echo "$0: template validation failed; aborting before building the layer" >&2
    exit 1
  fi
  trimmed_preflight="$(trim "${preflight_out}")"
  if [[ -z "${trimmed_preflight}" ]]; then
    echo "$0: template validation produced empty output; aborting before building the layer" >&2
    exit 1
  fi
  unset preflight_out trimmed_preflight

  tmp_dir="${TMPDIR:-/tmp}"
  meta="$(mktemp "${tmp_dir%/}/oh-layer-meta.XXXXXX")"
  echo "Building and pushing ${layer_tag} (${platform})..." >&2
  "${DOCKER}" buildx build \
    --platform "${platform}" \
    --provenance=false \
    --sbom=false \
    --push \
    --build-arg "AGENT_SERVER_VERSION=${layer_version}" \
    -t "${layer_tag}" \
    --metadata-file "${meta}" \
    "${LAYER_DIR}" >&2

  if ! digest="$("${PYTHON}" -I -c '
import json, sys
try:
    with open(sys.argv[1], encoding="utf-8") as f:
        data = json.load(f)
except (OSError, ValueError) as exc:
    sys.stderr.write(f"cannot parse build metadata: {exc}\n")
    sys.exit(1)
val = data.get("containerimage.digest", "") if isinstance(data, dict) else ""
if isinstance(val, str):
    print(val)
' "${meta}")"; then
    echo "$0: failed to read containerimage.digest for ${layer_tag}" >&2
    exit 1
  fi
  if [[ ! "${digest}" =~ ^sha256:[0-9a-f]{64}$ ]]; then
    echo "$0: docker buildx build reported no valid containerimage.digest for ${layer_tag} (got '${digest:-empty}')" >&2
    exit 1
  fi
  layer_image="${layer_repo}@${digest}"
  echo "Layer image: ${layer_image}" >&2
fi

if ! manifest="$(render_template "${layer_image}" "${session_key}")"; then
  exit 1
fi
trimmed_manifest="$(trim "${manifest}")"
if [[ -z "${trimmed_manifest}" ]]; then
  echo "$0: ate-env manifest template produced empty output" >&2
  exit 1
fi
unset trimmed_manifest

if [[ "${print_manifest}" -eq 1 ]]; then
  printf '%s\n' "${manifest}"
else
  printf '%s\n' "${manifest}" | "${KUBECTL_ATE}" create actor-template -f -
fi
