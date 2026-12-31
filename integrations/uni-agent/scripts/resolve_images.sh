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
#
# Resolve task-image tags to digest-pinned references the cluster can pull.
#
#   resolve_images.sh IMAGES_TXT REGISTRY_REPO [OUT_JSON] [PARALLEL]
#
# IMAGES_TXT     one Docker Hub tag reference per line (from
#                `python -m uni_agent_substrate.datasets --images-out`). Digest-pinned (`@`)
#                references are rejected in proxy and mirror modes. Blank lines and `#` comments
#                are ignored; duplicate entries are deduplicated while preserving order in proxy
#                and mirror modes.
# REGISTRY_REPO  either an Artifact Registry *remote* repository that proxies Docker Hub
#                (e.g. REGION-docker.pkg.dev/PROJECT/<dockerhub-remote-repo>): no copy, the digest is
#                resolved through the proxy and the image is fetched lazily on first pull;
#                or, with MODE=mirror, a standard repository to copy images into by digest
#                (same approach as benchmarking/swebench/mirror-images.sh; skips tags whose digest
#                already matches in REGISTRY_REPO).
#                MODE=arapi lists an Artifact Registry *standard* repository through the AR API
#                (`gcloud artifacts docker images list --include-tags`; no registry traffic, works
#                where *-docker.pkg.dev is unreachable) and maps each tag to its digest there.
#                MODE=hubapi resolves digests through Docker Hub's tags API instead of registry
#                manifest requests (the proxy path is still what gets written): thousands of tags
#                resolve in minutes without hitting Docker Hub's pull rate limit. Pulling the images
#                later still counts against that limit, so give the remote repository upstream
#                Docker Hub credentials before booting thousands of distinct images.
# OUT_JSON       mapping {tag ref: digest ref} consumed by `datasets --image-digests` and
#                by the ate_env provider (default images.json). Written atomically in all modes and
#                checkpointed every CHECKPOINT_INTERVAL resolved images during mirror and proxy runs.
#
# Optional environment variables:
#   MIRROR_NAME_SEP       replaces "/" in the destination repository path under REGISTRY_REPO
#                         (default "/"): e.g. MIRROR_NAME_SEP=- flattens a/b to a-b (proxy, mirror,
#                         hubapi, and arapi modes alike). In proxy and mirror modes, ":" in a
#                         source host:port prefix is replaced with "-" in the destination path.
#   MIRROR_SOURCE_PREFIX  upstream registry prefix for MODE=mirror only (e.g. mirror.gcr.io or an
#                         Artifact Registry remote repository). Rewrites bare and docker.io/-prefixed
#                         Docker Hub references while keeping the original trimmed reference as the
#                         key in OUT_JSON. Single-segment names get a library/ prefix; refs with
#                         other registry hosts (including index.docker.io and registry-1.docker.io)
#                         stay unchanged. Does not apply MIRROR_NAME_SEP.
#   CHECKPOINT_INTERVAL   resolved images between atomic OUT_JSON checkpoints (default 10; 0 writes
#                         only at completion or on INT/TERM).
#   CRANE_TOKEN_TTL       seconds before refreshing the minted gcloud OAuth token (default 2700).
#   CRANE_MAX_ATTEMPTS    total attempts per crane call on transient errors (default 5).
#   CRANE_RETRY_BASE_SEC  initial exponential backoff delay in seconds (default 1). Doubles up to
#                         60 s; 0 disables sleeping; values above 60 are kept without clamping down.
#
# Needs crane (go install github.com/google/go-containerregistry/cmd/crane@latest) and python3 for
# proxy and mirror modes; hubapi mode needs only python3, and arapi mode needs gcloud and python3.
# For target Google registries requiring gcloud auth (or Docker configs using
# docker-credential-gcloud), parallel crane runs mint one OAuth token via
# `gcloud auth print-access-token` into a private temporary DOCKER_CONFIG and refresh it
# periodically and on HTTP 401 so workers do not race on docker-credential-gcloud.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=hack/util/crane-mirror.sh
source "${SCRIPT_DIR}/../../../hack/util/crane-mirror.sh"

IMAGES="${1:?images.txt}"
REPO="${2:?registry repo}"
OUT="${3:-images.json}"
PAR="${4:-8}"
MODE="${MODE:-proxy}"
SEP="${MIRROR_NAME_SEP:-/}"
SRC_PREFIX="${MIRROR_SOURCE_PREFIX:-}"
CHECKPOINT_INTERVAL="${CHECKPOINT_INTERVAL:-10}"

case "${MODE}" in
  proxy|mirror|hubapi|arapi) ;;
  *)
    echo "MODE must be proxy, mirror, hubapi, or arapi (got '${MODE}')" >&2
    exit 2
    ;;
esac

if [[ ! -r "${IMAGES}" || -d "${IMAGES}" ]]; then
  echo "images file is not a readable file: ${IMAGES}" >&2
  exit 2
fi
while [[ "${REPO}" == */ ]]; do REPO="${REPO%/}"; done
if [[ -z "${REPO}" ]]; then
  echo "REGISTRY_REPO must not be empty" >&2
  exit 2
fi
if [[ "${SEP}" =~ [[:space:]] ]]; then
  echo "MIRROR_NAME_SEP must not contain whitespace" >&2
  exit 2
fi
if [[ ! "${PAR}" =~ ^[1-9][0-9]*$ ]]; then
  echo "PARALLEL must be a positive integer (got '${PAR}')" >&2
  exit 2
fi
if [[ ! "${CHECKPOINT_INTERVAL}" =~ ^(0|[1-9][0-9]*)$ ]]; then
  echo "CHECKPOINT_INTERVAL must be a non-negative integer without leading zeros (got '${CHECKPOINT_INTERVAL}')" >&2
  exit 2
fi
if [[ -n "${SRC_PREFIX}" ]]; then
  if [[ "${MODE}" != "mirror" ]]; then
    echo "MIRROR_SOURCE_PREFIX is only supported with MODE=mirror (got MODE='${MODE}')" >&2
    exit 2
  fi
  if [[ "${SRC_PREFIX}" =~ [[:space:]] ]]; then
    echo "MIRROR_SOURCE_PREFIX must not contain whitespace" >&2
    exit 2
  fi
  while [[ "${SRC_PREFIX}" == */ ]]; do SRC_PREFIX="${SRC_PREFIX%/}"; done
  if [[ -z "${SRC_PREFIX}" ]]; then
    echo "MIRROR_SOURCE_PREFIX must not be only slashes" >&2
    exit 2
  fi
fi

command -v python3 >/dev/null || { echo "python3 not found on PATH" >&2; exit 1; }
case "${MODE}" in
  hubapi) ;;
  arapi)
    command -v gcloud >/dev/null || { echo "gcloud not found on PATH" >&2; exit 1; }
    ;;
  *)
    crane_mirror_validate_config || exit $?
    command -v crane >/dev/null || { echo "crane not found on PATH" >&2; exit 1; }
    ;;
esac

OUT_ABS="$(python3 -c 'import os, sys; print(os.path.abspath(sys.argv[1]))' "${OUT}")"
if [[ -e "${OUT_ABS}" ]]; then
  python3 - "${OUT_ABS}" <<'PY'
import json, sys
path = sys.argv[1]
try:
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
except (OSError, json.JSONDecodeError) as exc:
    print(f"existing output file {path} is not valid JSON: {exc}", file=sys.stderr)
    sys.exit(1)
if not isinstance(data, dict):
    print(f"existing output file {path} must be a JSON object", file=sys.stderr)
    sys.exit(1)
PY
fi

tmp="$(mktemp -d)"
chmod 700 "${tmp}"
xargs_pid=""
STATE_LOCK="${tmp}/state.lock"
MAP_FILE="${tmp}/map.txt"
FAILED_LOG="${tmp}/failed.txt"
COPIED_LOG="${tmp}/copied.txt"
SKIPPED_LOG="${tmp}/skipped.txt"
COUNT_FILE="${tmp}/resolved.count"
: > "${MAP_FILE}"
: > "${FAILED_LOG}"
: > "${COPIED_LOG}"
: > "${SKIPPED_LOG}"
printf '0\n' > "${COUNT_FILE}"

state_op() {
  local op="$1"
  shift
  python3 - "${STATE_LOCK}" "${MAP_FILE}" "${FAILED_LOG}" "${COPIED_LOG}" "${SKIPPED_LOG}" \
    "${COUNT_FILE}" "${OUT_ABS}" "${CHECKPOINT_INTERVAL}" "${op}" "$@" <<'PY'
import fcntl
import json
import os
import sys
import tempfile

(
    lock_file,
    map_file,
    failed_log,
    copied_log,
    skipped_log,
    count_file,
    out_abs,
    ckpt_str,
    op,
    *rest,
) = sys.argv[1:]
ckpt_interval = int(ckpt_str)


def atomic_merge_write(out_display: str = "", print_summary: bool = False) -> None:
    pairs: dict[str, str] = {}
    with open(map_file, encoding="utf-8") as f:
        for line in f:
            s = line.strip()
            if not s:
                continue
            k, v = s.split(None, 1)
            pairs[k] = v.strip()
    existing: dict[str, str] = {}
    try:
        with open(out_abs, encoding="utf-8") as f:
            loaded = json.load(f)
        if not isinstance(loaded, dict):
            raise ValueError(f"{out_abs} must contain a JSON object")
        existing = loaded
    except FileNotFoundError:
        pass
    existing.update(pairs)
    parent = os.path.dirname(os.path.abspath(out_abs))
    os.makedirs(parent, exist_ok=True)
    try:
        mode = os.stat(out_abs).st_mode & 0o777
    except FileNotFoundError:
        umask = os.umask(0)
        os.umask(umask)
        mode = 0o666 & ~umask
    tmp_path = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=parent, prefix=".images-", suffix=".tmp", delete=False
        ) as tf:
            tmp_path = tf.name
            json.dump(existing, tf, indent=1, sort_keys=True)
            tf.write("\n")
            tf.flush()
            os.fsync(tf.fileno())
        os.chmod(tmp_path, mode)
        os.replace(tmp_path, out_abs)
    except BaseException:
        if tmp_path:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
        raise
    if print_summary:
        print(f"resolved {len(pairs)} images -> {out_display} ({len(existing)} total)")


fd = os.open(lock_file, os.O_CREAT | os.O_RDWR, 0o600)
try:
    fcntl.flock(fd, fcntl.LOCK_EX)
    if op == "flush":
        out_display, print_flag = rest[0], rest[1]
        atomic_merge_write(out_display=out_display, print_summary=(print_flag == "1"))
    elif op == "record":
        kind = rest[0]
        ref = rest[1]
        dst_ref = rest[2] if len(rest) > 2 else ""
        if kind == "failed":
            with open(failed_log, "a", encoding="utf-8") as f:
                f.write(f"{ref}\n")
        else:
            with open(map_file, "a", encoding="utf-8") as f:
                f.write(f"{ref} {dst_ref}\n")
            if kind == "copied":
                with open(copied_log, "a", encoding="utf-8") as f:
                    f.write(f"{ref}\n")
            elif kind == "skipped":
                with open(skipped_log, "a", encoding="utf-8") as f:
                    f.write(f"{ref}\n")
            with open(count_file, "r+", encoding="utf-8") as cf:
                count = int(cf.read().strip() or "0") + 1
                cf.seek(0)
                cf.write(f"{count}\n")
                cf.truncate()
            if ckpt_interval > 0 and count % ckpt_interval == 0:
                try:
                    atomic_merge_write()
                except Exception as exc:
                    print(f"checkpoint write failed for {out_abs}: {exc}", file=sys.stderr)
                    sys.exit(3)
    else:
        raise ValueError(f"unknown state_op: {op}")
finally:
    os.close(fd)
PY
}

write_images_json() {
  state_op flush "$1" "$2"
}

record_result() {
  state_op record "$@"
}

# shellcheck disable=SC2329
cleanup() {
  local rc=$?
  trap - EXIT INT TERM
  crane_stop_supervisor "${xargs_pid}"
  xargs_pid=""
  rm -rf "${tmp}"
  exit "${rc}"
}

# shellcheck disable=SC2329
on_signal() {
  local sig="$1"
  trap '' INT TERM
  crane_stop_supervisor "${xargs_pid}"
  xargs_pid=""
  if [[ -s "${MAP_FILE}" ]]; then
    if ! write_images_json "${OUT}" 0; then
      echo "warning: failed to flush ${OUT} on ${sig}" >&2
    fi
  fi
  trap - EXIT INT TERM
  rm -rf "${tmp}"
  kill -"${sig}" "$$"
}

trap cleanup EXIT
trap 'on_signal INT' INT
trap 'on_signal TERM' TERM

resolve_mirror_source() {
  local name="$1"
  local tag="$2"
  local stripped first
  if [[ -z "${SRC_PREFIX}" ]]; then
    RESOLVED_SRC_REPO="${name}"
    RESOLVED_SRC="${name}:${tag}"
    return 0
  fi
  if [[ "${name}" == docker.io/* ]]; then
    stripped="${name#docker.io/}"
    if [[ "${stripped}" != */* ]]; then
      stripped="library/${stripped}"
    fi
    RESOLVED_SRC_REPO="${SRC_PREFIX}/${stripped}"
    RESOLVED_SRC="${RESOLVED_SRC_REPO}:${tag}"
    return 0
  fi
  if [[ "${name}" != */* ]]; then
    RESOLVED_SRC_REPO="${SRC_PREFIX}/library/${name}"
    RESOLVED_SRC="${RESOLVED_SRC_REPO}:${tag}"
    return 0
  fi
  first="${name%%/*}"
  if [[ "${first}" == *.* || "${first}" == *:* || "${first}" == "localhost" ]]; then
    RESOLVED_SRC_REPO="${name}"
    RESOLVED_SRC="${name}:${tag}"
    return 0
  fi
  RESOLVED_SRC_REPO="${SRC_PREFIX}/${name}"
  RESOLVED_SRC="${RESOLVED_SRC_REPO}:${tag}"
}

resolve_one() {
  local ref="$1" name tag dst_path dst digest dst_digest
  if [[ "${ref}" =~ [[:space:]] ]]; then
    echo "invalid image reference (contains whitespace): ${ref}" >&2
    return 1
  fi
  if [[ "${ref}" == -* ]]; then
    echo "invalid image reference (starts with '-'): ${ref}" >&2
    return 1
  fi
  if [[ "${ref}" == *@* ]]; then
    echo "digest-pinned reference is not supported (expected tag reference): ${ref}" >&2
    return 1
  fi
  # The tag colon follows the last slash; a registry host:port colon is not a tag.
  if [[ "${ref##*/}" == *:* ]]; then
    name="${ref%:*}"
    tag="${ref##*:}"
  else
    name="${ref}"
    tag="latest"
  fi
  if [[ -z "${name}" || -z "${tag}" ]]; then
    echo "invalid image reference: ${ref}" >&2
    return 1
  fi
  dst_path="${name#docker.io/}"
  # OCI repository subpaths disallow ":", so replace host:port colons with "-".
  dst_path="${dst_path//:/-}"
  # Disable Bash 5.2+ patsub_replacement instead of quoting ${SEP}, which stays
  # compatible with Bash 3.2-4.2.
  shopt -u patsub_replacement 2>/dev/null || true
  dst="${REPO}/${dst_path//\//${SEP}}"

  if [[ "${MODE}" == "mirror" ]]; then
    resolve_mirror_source "${name}" "${tag}"
    digest="$(crane_run_capture digest -- "${RESOLVED_SRC}")" || return 1
    if ! crane_is_valid_digest "${digest}"; then
      echo "invalid digest returned for ${RESOLVED_SRC}" >&2
      return 1
    fi
    dst_digest="$(crane_digest_if_present "${dst}:${tag}")" || return 1
    if [[ -n "${dst_digest}" && "${dst_digest}" == "${digest}" ]]; then
      echo "skip ${ref} (same digest)" >&2
      record_result "skipped" "${ref}" "${dst}@${digest}" || return 3
      return 0
    fi
    crane_run copy -- "${RESOLVED_SRC_REPO}@${digest}" "${dst}:${tag}" || return 1
    echo "copied ${ref} ${digest}" >&2
    record_result "copied" "${ref}" "${dst}@${digest}" || return 3
  else
    digest="$(crane_run_capture digest -- "${dst}:${tag}")" || return 1
    if ! crane_is_valid_digest "${digest}"; then
      echo "invalid digest returned for ${dst}:${tag}" >&2
      return 1
    fi
    record_result "resolved" "${ref}" "${dst}@${digest}" || return 3
  fi
}

export FAILED_LOG
xargs_rc=0

if [[ "${MODE}" == "hubapi" ]]; then
  python3 - "${IMAGES}" "${REPO}" "${SEP}" > "${MAP_FILE}" <<'PY'
import collections, json, os, sys, time, urllib.parse, urllib.request
refs = [l.strip() for l in open(sys.argv[1]) if l.strip() and not l.startswith("#")]
repo, sep = sys.argv[2], sys.argv[3]
def split_ref(ref):  # (name, tag); the tag colon follows the last slash, a registry host:port colon does not
    name, _, tag = ref.rpartition(":") if ":" in ref.rsplit("/", 1)[-1] else (ref, "", "latest")
    name = name.replace("docker.io/", "")
    return ("library/" + name if "/" not in name else name), tag
def dst(name):
    return f"{repo}/{name.removeprefix('library/').replace('/', sep)}"
by_repo = collections.defaultdict(dict)
for ref in refs:
    name, tag = split_ref(ref)
    by_repo[name][tag] = ref
def get(url, tries=8):
    for i in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "resolve_images.sh"}), timeout=60) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code in (403, 429, 500, 502, 503) and i < tries - 1:   # 403 is how hub.docker.com throttles too
                time.sleep(2 ** i); continue
            raise
missing = 0
for name, tags in by_repo.items():
    wanted = dict(tags)
    url = f"https://hub.docker.com/v2/repositories/{name}/tags?page_size=100"
    while url and wanted:
        try:
            page = get(url)
        except Exception as e:
            print(f"FAILED listing {name}: {e}", file=sys.stderr); break   # its tags fall through to the direct lookups
        for t in page.get("results", []):
            if t["name"] in wanted and t.get("digest"):
                print(wanted.pop(t["name"]), f"{dst(name)}@{t['digest']}")
        url = page.get("next")
    for tag, ref in wanted.items():   # not on a page (deleted tag?): one direct lookup
        try:
            d = get(f"https://hub.docker.com/v2/repositories/{name}/tags/{urllib.parse.quote(tag)}")
            print(ref, f"{dst(name)}@{d['digest']}")
        except Exception as e:
            missing += 1; print(f"FAILED {ref}: {e}", file=sys.stderr); open(os.environ["FAILED_LOG"], "a").write(ref + "\n")
print(f"hubapi: {len(refs) - missing} resolved, {missing} failed", file=sys.stderr)
PY
elif [[ "${MODE}" == "arapi" ]]; then
  gcloud artifacts docker images list "${REPO}" --include-tags --format=json > "${tmp}/ar.json"
  python3 - "${IMAGES}" "${REPO}" "${SEP}" "${tmp}/ar.json" > "${MAP_FILE}" <<'PY'
import json, os, sys
refs = [l.strip() for l in open(sys.argv[1]) if l.strip() and not l.startswith("#")]
repo, sep = sys.argv[2], sys.argv[3]
def split_ref(ref):  # (name, tag); the tag colon follows the last slash, a registry host:port colon does not
    name, _, tag = ref.rpartition(":") if ":" in ref.rsplit("/", 1)[-1] else (ref, "", "latest")
    name = name.replace("docker.io/", "")
    return ("library/" + name if "/" not in name else name), tag
index = {}
for img in json.load(open(sys.argv[4])):
    tags = img.get("tags") or []
    if isinstance(tags, str):
        tags = [t for t in tags.split(",") if t]
    for t in tags:
        index[(img["package"], t)] = img["version"]
missing = 0
for ref in refs:
    name, tag = split_ref(ref)
    package = f"{repo}/{name.removeprefix('library/').replace('/', sep)}"
    digest = index.get((package, tag))
    if digest:
        print(ref, f"{package}@{digest}")
    else:
        missing += 1; print(f"FAILED {ref}: not in {repo}", file=sys.stderr); open(os.environ["FAILED_LOG"], "a").write(ref + "\n")
print(f"arapi: {len(refs) - missing} resolved, {missing} failed", file=sys.stderr)
PY
else
  # Read IMAGES once (supporting process substitution), trim, skip comments/blanks,
  # and deduplicate while preserving order.
  python3 - "${IMAGES}" "${tmp}/items.nul" "${tmp}/items.txt" <<'PY'
import sys
seen: set[str] = set()
with (
    open(sys.argv[1], encoding="utf-8") as src,
    open(sys.argv[2], "wb") as dst_nul,
    open(sys.argv[3], "w", encoding="utf-8") as dst_txt,
):
    for line in src:
        s = line.strip()
        if not s or s.startswith("#") or s in seen:
            continue
        seen.add(s)
        dst_nul.write(s.encode("utf-8") + b"\0")
        dst_txt.write(s + "\n")
PY

  if [[ -s "${tmp}/items.nul" ]]; then
    if [[ "${MODE}" == "mirror" ]]; then
      crane_auth_init "${tmp}" "${tmp}/items.txt" "${REPO}" "${SRC_PREFIX}" || exit $?
    else
      crane_auth_init "${tmp}" - "${REPO}" || exit $?
    fi
    crane_mirror_export
    export REPO MODE SEP SRC_PREFIX OUT_ABS CHECKPOINT_INTERVAL
    export STATE_LOCK MAP_FILE FAILED_LOG COPIED_LOG SKIPPED_LOG COUNT_FILE
    export -f resolve_mirror_source resolve_one state_op record_result

    # shellcheck disable=SC2016
    worker_cmd='
      set -uo pipefail
      [[ -n "${1:-}" ]] || exit 0
      rc=0
      resolve_one "$1" || rc=$?
      if [[ "${rc}" -eq 3 ]]; then
        exit 3
      elif [[ "${rc}" -ne 0 ]]; then
        echo "FAILED $1" >&2
        record_result failed "$1" || exit 3
      fi
    '
    crane_run_xargs_supervised "${tmp}/items.nul" "${PAR}" "${worker_cmd}" &
    xargs_pid=$!
    wait "${xargs_pid}" || xargs_rc=$?
    xargs_pid=""
  fi

  if [[ "${MODE}" == "mirror" ]]; then
    copied_n="$(wc -l < "${COPIED_LOG}" | tr -d '[:space:]')"
    skipped_n="$(wc -l < "${SKIPPED_LOG}" | tr -d '[:space:]')"
    failed_n="$(wc -l < "${FAILED_LOG}" | tr -d '[:space:]')"
    echo "mirror: ${copied_n} copied, ${skipped_n} skipped, ${failed_n} failed" >&2
  fi
fi

write_images_json "${OUT}" 1

if [[ -s "${FAILED_LOG}" ]]; then
  failed_count="$(wc -l < "${FAILED_LOG}" | tr -d '[:space:]')"
  echo "${failed_count} images did not resolve (listed above); the map is partial" >&2
  exit 1
fi
if [[ "${xargs_rc}" -ne 0 ]]; then
  echo "worker exited with status ${xargs_rc}" >&2
  exit 1
fi
