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

# Shared auth, retry, and process-group helpers for parallel crane invocations.
#
# Sourced by integrations/uni-agent/scripts/resolve_images.sh and
# benchmarking/swebench/mirror-images.sh.
#
# Environment variables:
#   CRANE_TOKEN_TTL       Seconds before refreshing a minted gcloud OAuth token (default: 2700).
#   CRANE_MAX_ATTEMPTS    Total attempts per crane call on transient errors (default: 5).
#   CRANE_RETRY_BASE_SEC  Initial exponential backoff delay in seconds (default: 1). Doubles up to
#                         60 s; 0 disables sleeping; values above 60 are kept without clamping down.

CRANE_AUTH_ENABLED=0
CRANE_AUTH_GEN=0
CRANE_AUTH_STATE=""
CRANE_DOCKER_CONFIG=""
CRANE_WORK_TMP=""

crane_mirror_validate_config() {
  CRANE_TOKEN_TTL="${CRANE_TOKEN_TTL:-2700}"
  CRANE_MAX_ATTEMPTS="${CRANE_MAX_ATTEMPTS:-5}"
  CRANE_RETRY_BASE_SEC="${CRANE_RETRY_BASE_SEC:-1}"

  if [[ ! "${CRANE_TOKEN_TTL}" =~ ^[1-9][0-9]*$ ]]; then
    echo "CRANE_TOKEN_TTL must be a positive integer (got '${CRANE_TOKEN_TTL}')" >&2
    return 2
  fi
  if [[ ! "${CRANE_MAX_ATTEMPTS}" =~ ^[1-9][0-9]*$ ]]; then
    echo "CRANE_MAX_ATTEMPTS must be a positive integer (got '${CRANE_MAX_ATTEMPTS}')" >&2
    return 2
  fi
  if [[ ! "${CRANE_RETRY_BASE_SEC}" =~ ^(0|[1-9][0-9]*)$ ]]; then
    echo "CRANE_RETRY_BASE_SEC must be a non-negative integer without leading zeros (got '${CRANE_RETRY_BASE_SEC}')" >&2
    return 2
  fi
}

# crane_auth_init WORK_TMP REFS_FILE_OR_DASH [REF_OR_REPO...]
# Inspects the caller's Docker config and target registry hosts. When any
# target Google registry requires gcloud auth (or credsStore/credHelpers
# references gcloud), creates a private temporary DOCKER_CONFIG (0700 dir, 0600
# files) with gcloud credential helpers stripped so parallel crane workers
# never race on docker-credential-gcloud. Mints one OAuth access token for
# managed Google target hosts only (never for non-Google hosts or mirror.gcr.io).
crane_auth_init() {
  local work_tmp="$1"
  local refs_file="$2"
  shift 2

  CRANE_WORK_TMP="${work_tmp}"
  CRANE_AUTH_STATE="${work_tmp}/auth-state"
  CRANE_DOCKER_CONFIG="${work_tmp}/docker-config"
  CRANE_AUTH_ENABLED=0
  CRANE_AUTH_GEN=0

  command -v python3 >/dev/null || { echo "python3 not found on PATH" >&2; return 1; }

  local orig_dir="${DOCKER_CONFIG:-${HOME:+${HOME}/.docker}}"
  local orig_cfg=""
  if [[ -n "${orig_dir}" ]]; then
    orig_cfg="${orig_dir}/config.json"
  fi

  local plan_out
  plan_out="$(python3 - "${orig_cfg}" "${CRANE_AUTH_STATE}" "${CRANE_DOCKER_CONFIG}" "${refs_file}" "$@" <<'PY'
import json
import os
import re
import sys
import tempfile

orig_cfg, state_dir, docker_dir, refs_file, *extra_refs = sys.argv[1:]
GCLOUD_HELPERS = {"gcloud", "docker-credential-gcloud"}
AUTO_GOOGLE_HOST_RE = re.compile(r"^(?:[a-z0-9-]+-docker\.pkg\.dev|(?:(?:us|eu|asia)\.)?gcr\.io)$")
ANY_GOOGLE_HOST_RE = re.compile(r"^(?:[a-z0-9-]+-docker\.pkg\.dev|(?:[a-z0-9-]+\.)?gcr\.io)$")
STATIC_AUTH_KEYS = ("auth", "username", "identitytoken", "registrytoken")


def norm_host(raw: str) -> str:
    s = raw.strip().lower()
    if s.startswith("https://"):
        s = s[len("https://"):]
    elif s.startswith("http://"):
        s = s[len("http://"):]
    return s.split("/", 1)[0]


def strip_default_tls_port(host: str) -> str:
    return host[:-4] if host.endswith(":443") else host


def is_auto_google_host(host: str) -> bool:
    base = strip_default_tls_port(host)
    return base != "mirror.gcr.io" and bool(AUTO_GOOGLE_HOST_RE.match(base))


def is_any_google_host(host: str) -> bool:
    base = strip_default_tls_port(host)
    return base != "mirror.gcr.io" and bool(ANY_GOOGLE_HOST_RE.match(base))


def extract_host(ref: str, *, allow_bare: bool) -> str:
    ref = ref.strip()
    if not ref:
        return ""
    if ref.startswith("https://"):
        ref = ref[len("https://"):]
    elif ref.startswith("http://"):
        ref = ref[len("http://"):]
    if not allow_bare and "/" not in ref:
        return ""
    first = ref.split("/", 1)[0]
    if "." in first or ":" in first or first == "localhost":
        return first.lower()
    return ""


def write_atomic_private(path: str, data: str) -> None:
    parent = os.path.dirname(path)
    tmp_path = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=parent, prefix=".cfg-", suffix=".tmp", delete=False
        ) as tf:
            tmp_path = tf.name
            os.chmod(tmp_path, 0o600)
            tf.write(data)
            tf.flush()
            os.fsync(tf.fileno())
        os.replace(tmp_path, path)
    except BaseException:
        if tmp_path:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
        raise


config = {}
if orig_cfg and os.path.exists(orig_cfg):
    try:
        with open(orig_cfg, encoding="utf-8") as f:
            config = json.load(f)
    except (OSError, json.JSONDecodeError) as exc:
        print(f"failed to read Docker config {orig_cfg}: {exc}", file=sys.stderr)
        sys.exit(1)
    if not isinstance(config, dict):
        print(f"Docker config {orig_cfg} must be a JSON object", file=sys.stderr)
        sys.exit(1)

raw_helpers = config.get("credHelpers")
if raw_helpers is None:
    raw_helpers = {}
if not isinstance(raw_helpers, dict):
    print(f"Docker config {orig_cfg}: credHelpers must be a JSON object", file=sys.stderr)
    sys.exit(1)

raw_auths = config.get("auths")
if raw_auths is None:
    raw_auths = {}
if not isinstance(raw_auths, dict):
    print(f"Docker config {orig_cfg}: auths must be a JSON object", file=sys.stderr)
    sys.exit(1)

raw_store = config.get("credsStore")
if raw_store is not None and not isinstance(raw_store, str):
    print(f"Docker config {orig_cfg}: credsStore must be a string", file=sys.stderr)
    sys.exit(1)
creds_store = (raw_store or "").strip()
store_is_gcloud = creds_store in GCLOUD_HELPERS
store_is_other = bool(creds_store) and not store_is_gcloud

gcloud_helper_hosts: set[str] = set()
other_helper_hosts: set[str] = set()
for k, v in raw_helpers.items():
    if not isinstance(k, str):
        continue
    h = norm_host(k)
    val = v.strip() if isinstance(v, str) else ""
    if val in GCLOUD_HELPERS:
        if h:
            gcloud_helper_hosts.add(h)
    elif val:
        if h:
            other_helper_hosts.add(h)

gcloud_helper_bases = {strip_default_tls_port(h) for h in gcloud_helper_hosts}
other_helper_bases = {strip_default_tls_port(h) for h in other_helper_hosts}

static_auth_bases: set[str] = set()
for k, v in raw_auths.items():
    if not isinstance(k, str) or not isinstance(v, dict):
        continue
    if any(isinstance(v.get(ak), str) and v.get(ak) for ak in STATIC_AUTH_KEYS):
        h = norm_host(k)
        if h:
            static_auth_bases.add(strip_default_tls_port(h))

target_hosts: set[str] = set()
for r in extra_refs:
    h = extract_host(r, allow_bare=True)
    if h:
        target_hosts.add(h)
if refs_file != "-":
    try:
        with open(refs_file, encoding="utf-8") as f:
            for line in f:
                s = line.strip()
                if s and not s.startswith("#"):
                    h = extract_host(s, allow_bare=False)
                    if h:
                        target_hosts.add(h)
    except OSError as exc:
        print(f"failed to read refs file {refs_file}: {exc}", file=sys.stderr)
        sys.exit(1)

managed: set[str] = set()
for h in sorted(target_hosts):
    base = strip_default_tls_port(h)
    has_gcloud_helper = h in gcloud_helper_hosts or base in gcloud_helper_bases
    if has_gcloud_helper:
        if is_any_google_host(h):
            managed.add(h)
            if base != h:
                managed.add(base)
        elif base != "mirror.gcr.io":
            print(
                f"warning: stripping gcloud credHelper for non-Google registry {h}",
                file=sys.stderr,
            )
        continue
    if not is_auto_google_host(h):
        continue
    if h in other_helper_hosts or base in other_helper_bases:
        continue
    if base in static_auth_bases and not store_is_gcloud:
        continue
    if store_is_other:
        continue
    managed.add(h)
    if base != h:
        managed.add(base)

managed_bases = {strip_default_tls_port(h) for h in managed}
needs_sanitized = bool(managed) or bool(gcloud_helper_hosts) or store_is_gcloud
if not needs_sanitized:
    print("none")
    sys.exit(0)

os.makedirs(state_dir, mode=0o700, exist_ok=True)
os.chmod(state_dir, 0o700)
os.makedirs(docker_dir, mode=0o700, exist_ok=True)
os.chmod(docker_dir, 0o700)

base_cfg = dict(config)
if store_is_gcloud:
    base_cfg.pop("credsStore", None)

new_helpers = {
    k: v
    for k, v in raw_helpers.items()
    if not (isinstance(v, str) and v.strip() in GCLOUD_HELPERS)
}
# When a non-gcloud credsStore (such as desktop or osxkeychain) remains active,
# Docker's GetCredentialsStore ignores auths unless credHelpers maps the host
# explicitly to "". Set "" for every managed host and every stripped gcloud
# host that has no non-gcloud helper.
if store_is_other:
    for h in sorted(managed | gcloud_helper_hosts):
        if h and h not in new_helpers and h not in other_helper_hosts:
            new_helpers[h] = ""

if new_helpers:
    base_cfg["credHelpers"] = new_helpers
else:
    base_cfg.pop("credHelpers", None)

new_auths = {
    k: v
    for k, v in raw_auths.items()
    if not (isinstance(k, str) and strip_default_tls_port(norm_host(k)) in managed_bases)
}
if new_auths or managed:
    base_cfg["auths"] = new_auths
else:
    base_cfg.pop("auths", None)

if not managed:
    write_atomic_private(
        os.path.join(docker_dir, "config.json"), json.dumps(base_cfg, indent=2) + "\n"
    )
    print("sanitized")
    sys.exit(0)

write_atomic_private(
    os.path.join(state_dir, "base-config.json"), json.dumps(base_cfg, indent=2) + "\n"
)
write_atomic_private(os.path.join(state_dir, "hosts.json"), json.dumps(sorted(managed)) + "\n")
print("managed")
PY
)" || return 1

  case "${plan_out}" in
    none)
      CRANE_AUTH_ENABLED=0
      ;;
    sanitized)
      CRANE_AUTH_ENABLED=0
      export DOCKER_CONFIG="${CRANE_DOCKER_CONFIG}"
      ;;
    managed)
      command -v gcloud >/dev/null || {
        echo "gcloud not found on PATH; install gcloud or configure static credentials in DOCKER_CONFIG" >&2
        return 1
      }
      CRANE_AUTH_ENABLED=1
      crane_auth_refresh 0 || return 1
      export DOCKER_CONFIG="${CRANE_DOCKER_CONFIG}"
      ;;
    *)
      echo "unexpected crane_auth_init state: ${plan_out}" >&2
      return 1
      ;;
  esac
}

# crane_auth_refresh EXPECTED_GEN
# Acquires the auth lock and, if the current token generation still matches
# EXPECTED_GEN, mints a fresh gcloud OAuth token and atomically replaces
# config.json before incrementing the generation metadata.
crane_auth_refresh() {
  local expected_gen="${1:-0}"
  if [[ "${CRANE_AUTH_ENABLED}" != "1" ]]; then
    return 1
  fi

  python3 - "${CRANE_AUTH_STATE}" "${CRANE_DOCKER_CONFIG}" "${expected_gen}" <<'PY'
import base64
import fcntl
import json
import os
import subprocess
import sys
import tempfile
import time

state_dir, docker_dir, expected_gen_str = sys.argv[1:]
expected_gen = int(expected_gen_str)
lock_path = os.path.join(state_dir, "lock")
meta_path = os.path.join(state_dir, "meta")
base_path = os.path.join(state_dir, "base-config.json")
hosts_path = os.path.join(state_dir, "hosts.json")
cfg_path = os.path.join(docker_dir, "config.json")


def write_atomic_private(path: str, data: str) -> None:
    parent = os.path.dirname(path)
    tmp_path = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=parent, prefix=".cfg-", suffix=".tmp", delete=False
        ) as tf:
            tmp_path = tf.name
            os.chmod(tmp_path, 0o600)
            tf.write(data)
            tf.flush()
            os.fsync(tf.fileno())
        os.replace(tmp_path, path)
    except BaseException:
        if tmp_path:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
        raise


def read_meta() -> tuple[int, int]:
    try:
        with open(meta_path, encoding="utf-8") as f:
            parts = f.read().split()
        if len(parts) >= 2:
            return int(parts[0]), int(parts[1])
    except (FileNotFoundError, ValueError):
        pass
    return 0, 0


fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
try:
    fcntl.flock(fd, fcntl.LOCK_EX)
    cur_gen, _ = read_meta()
    if cur_gen != expected_gen:
        sys.exit(0)

    env = dict(os.environ)
    env["CLOUDSDK_CORE_DISABLE_PROMPTS"] = "1"
    proc = subprocess.run(
        ["gcloud", "auth", "print-access-token"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    if proc.returncode != 0:
        if proc.stderr:
            sys.stderr.write(proc.stderr)
            if not proc.stderr.endswith("\n"):
                sys.stderr.write("\n")
        else:
            print("gcloud auth print-access-token failed", file=sys.stderr)
        sys.exit(proc.returncode or 1)

    token = proc.stdout.strip()
    if not token or any(c.isspace() for c in token):
        print("gcloud auth print-access-token returned an empty or malformed token", file=sys.stderr)
        sys.exit(1)

    with open(base_path, encoding="utf-8") as f:
        config = json.load(f)
    with open(hosts_path, encoding="utf-8") as f:
        hosts = json.load(f)

    auths = dict(config.get("auths") or {})
    encoded = base64.b64encode(f"oauth2accesstoken:{token}".encode("utf-8")).decode("ascii")
    for h in hosts:
        auths[h] = {"auth": encoded}
    config["auths"] = auths

    # Replace config.json before meta so readers observing the new generation
    # always see the updated token.
    write_atomic_private(cfg_path, json.dumps(config, indent=2) + "\n")
    write_atomic_private(meta_path, f"{cur_gen + 1} {int(time.time())}\n")
finally:
    os.close(fd)
PY
}

# crane_auth_ensure_fresh refreshes the token when CRANE_TOKEN_TTL has elapsed
# and stores the current generation in CRANE_AUTH_GEN.
crane_auth_ensure_fresh() {
  local gen=0 minted=0 now
  if [[ -r "${CRANE_AUTH_STATE}/meta" ]]; then
    read -r gen minted < "${CRANE_AUTH_STATE}/meta" || { gen=0; minted=0; }
  fi
  if [[ ! "${gen}" =~ ^(0|[1-9][0-9]*)$ || ! "${minted}" =~ ^(0|[1-9][0-9]*)$ ]]; then
    gen=0
    minted=0
  fi
  now="$(date +%s)" || return 1
  if (( gen == 0 || now - minted >= CRANE_TOKEN_TTL )); then
    crane_auth_refresh "${gen}" || return 1
    read -r gen minted < "${CRANE_AUTH_STATE}/meta" || {
      echo "missing auth metadata after refresh" >&2
      return 1
    }
    if [[ ! "${gen}" =~ ^[1-9][0-9]*$ ]]; then
      echo "invalid auth metadata after refresh" >&2
      return 1
    fi
  fi
  CRANE_AUTH_GEN="${gen}"
}

# crane_is_valid_digest checks that $1 matches the OCI digest grammar
# (algorithm:encoded) with no whitespace.
crane_is_valid_digest() {
  local LC_ALL=C
  local re='^[a-z0-9]+([+._-][a-z0-9]+)*:[A-Za-z0-9_=-]+$'
  [[ -n "${1:-}" && ! "$1" =~ [[:space:]] && "$1" =~ ${re} ]]
}

# crane_strip_request_urls strips leading "METHOD https://...: " prefixes from
# crane stderr so repository or tag names cannot trigger error-class regexes.
crane_strip_request_urls() {
  sed -E 's/([Gg][Ee][Tt]|[Hh][Ee][Aa][Dd]|[Pp][Oo][Ss][Tt]|[Pp][Uu][Tt]|[Pp][Aa][Tt][Cc][Hh]|[Dd][Ee][Ll][Ee][Tt][Ee])[[:space:]]+"?https?:\/\/[^[:space:]"]*"?:[[:space:]]*//g' "$1"
}

crane_is_auth_error() {
  crane_strip_request_urls "$1" | grep -Ei '(status code:?[[:space:]]*401([^0-9]|$)|HTTP/[0-9.]+[[:space:]]+401([^0-9]|$)|(^|[^0-9])401[[:space:]]+unauthorized|UNAUTHORIZED:|authentication required|token expired|invalid_token|no basic auth credentials)' >/dev/null
}

crane_is_not_found() {
  crane_strip_request_urls "$1" | grep -Ei '(status code:?[[:space:]]*404([^0-9]|$)|HTTP/[0-9.]+[[:space:]]+404([^0-9]|$)|(^|[^0-9])404[[:space:]]+not found|MANIFEST_UNKNOWN|NAME_UNKNOWN|manifest unknown|repository name not known)' >/dev/null
}

crane_is_transient_error() {
  local stripped
  if crane_is_not_found "$1"; then
    return 1
  fi
  stripped="$(crane_strip_request_urls "$1")"
  # Short-circuit explicit 403/DENIED before keyword matching so echoed words
  # like "timeout" or "eof" inside a permanent error body do not trigger retries.
  if printf '%s\n' "${stripped}" | grep -Ei '(status code:?[[:space:]]*403([^0-9]|$)|HTTP/[0-9.]+[[:space:]]+403([^0-9]|$)|(^|[^0-9])403[[:space:]]+forbidden|(^|[^[:alnum:]_])(DENIED|PERMISSION_DENIED):)' >/dev/null; then
    return 1
  fi
  if printf '%s\n' "${stripped}" | grep -E '(^|[^[:alnum:]_])(DENIED|PERMISSION_DENIED)([^[:alnum:]_]|$)' >/dev/null; then
    return 1
  fi
  printf '%s\n' "${stripped}" | grep -Ei '(status code:?[[:space:]]*(429|500|502|503|504)([^0-9]|$)|HTTP/[0-9.]+[[:space:]]+(429|500|502|503|504)([^0-9]|$)|(^|[^0-9])(429|500|502|503|504)[[:space:]]+(too many requests|internal server error|bad gateway|service unavailable|gateway timeout)|TOOMANYREQUESTS|too many requests|rate limit|INTERNAL_ERROR|UNAVAILABLE:|service unavailable|bad gateway|gateway timeout|temporarily unavailable|try again later|timeout|timed out|deadline exceeded|connection reset|connection refused|broken pipe|unexpected eof|(^|[^[:alnum:]_])eof($|[^[:alnum:]_])|tls handshake|client connection lost|stream error|goaway|temporary failure in name resolution|server misbehaving|i/o error)' >/dev/null
}

crane_run_inner() {
  local mode="$1"
  shift
  local out_f err_f rc attempt=1 auth_refreshed=0 gen_before delay cap shift_exp
  out_f="$(mktemp "${CRANE_WORK_TMP}/crane-out.XXXXXX")" || return 1
  err_f="$(mktemp "${CRANE_WORK_TMP}/crane-err.XXXXXX")" || {
    rm -f "${out_f}"
    return 1
  }

  while true; do
    gen_before=0
    if [[ "${CRANE_AUTH_ENABLED}" == "1" ]]; then
      if ! crane_auth_ensure_fresh; then
        rm -f "${out_f}" "${err_f}"
        return 1
      fi
      gen_before="${CRANE_AUTH_GEN}"
    fi

    : > "${out_f}"
    : > "${err_f}"
    rc=0
    crane "$@" >"${out_f}" 2>"${err_f}" || rc=$?
    if [[ "${rc}" -eq 0 ]]; then
      if [[ "${mode}" != "run" ]]; then
        cat "${out_f}"
      fi
      rm -f "${out_f}" "${err_f}"
      return 0
    fi

    if [[ "${CRANE_AUTH_ENABLED}" == "1" && "${auth_refreshed}" -eq 0 ]] && crane_is_auth_error "${err_f}"; then
      auth_refreshed=1
      if crane_auth_refresh "${gen_before}"; then
        continue
      fi
      cat "${err_f}" >&2
      rm -f "${out_f}" "${err_f}"
      return "${rc}"
    fi

    if [[ "${mode}" == "digest_optional" ]] && crane_is_not_found "${err_f}"; then
      rm -f "${out_f}" "${err_f}"
      return 0
    fi

    if (( attempt < CRANE_MAX_ATTEMPTS )) && crane_is_transient_error "${err_f}"; then
      if (( CRANE_RETRY_BASE_SEC > 0 )); then
        cap=60
        if (( CRANE_RETRY_BASE_SEC >= cap )); then
          delay="${CRANE_RETRY_BASE_SEC}"
        else
          shift_exp=$(( attempt - 1 ))
          if (( shift_exp > 10 )); then
            shift_exp=10
          fi
          delay=$(( CRANE_RETRY_BASE_SEC << shift_exp ))
          if (( delay > cap )); then
            delay="${cap}"
          fi
        fi
        sleep "${delay}"
      fi
      attempt=$(( attempt + 1 ))
      continue
    fi

    cat "${err_f}" >&2
    rm -f "${out_f}" "${err_f}"
    return "${rc}"
  done
}

# crane_run ARGS... executes crane, discarding stdout on success.
crane_run() {
  crane_run_inner "run" "$@"
}

# crane_run_capture ARGS... executes crane, printing stdout on success.
crane_run_capture() {
  crane_run_inner "capture" "$@"
}

# crane_digest_if_present REF prints REF's digest if it exists, prints nothing
# and returns 0 on 404/MANIFEST_UNKNOWN/NAME_UNKNOWN, and returns non-zero on
# all other errors.
crane_digest_if_present() {
  crane_run_inner "digest_optional" digest -- "$1"
}

# crane_run_xargs_supervised INPUT_NUL PARALLEL WORKER_CMD
# Invoke in a background subshell (`crane_run_xargs_supervised ... &`). Uses
# exec so $! is the Python supervisor PID directly; on INT or TERM, it
# terminates the entire xargs process group (SIGTERM then SIGKILL fallback) and
# waits until no worker or grandchild remains before exiting.
crane_run_xargs_supervised() {
  local input_nul="$1"
  local parallel="$2"
  local worker_cmd="$3"
  exec python3 - "${input_nul}" "${parallel}" "${worker_cmd}" <<'PY'
import os
import signal
import subprocess
import sys
import time

input_nul, parallel, worker_cmd = sys.argv[1:]
terminating = False
received_sig = 0
term_deadline: float | None = None
sigkill_sent = False
proc = None


def kill_group(pgid: int, sig: int) -> None:
    try:
        os.killpg(pgid, sig)
    except ProcessLookupError:
        pass


def group_alive(pgid: int) -> bool:
    try:
        os.killpg(pgid, 0)
        return True
    except ProcessLookupError:
        return False


def send_sigkill(pgid: int) -> None:
    global sigkill_sent
    if not sigkill_sent:
        sigkill_sent = True
        kill_group(pgid, signal.SIGKILL)


def handle_sig(signum: int, _frame: object) -> None:
    global terminating, received_sig, term_deadline
    received_sig = signum
    if terminating:
        return
    terminating = True
    term_deadline = time.monotonic() + 1.5
    if proc is not None:
        kill_group(proc.pid, signal.SIGTERM)


signal.signal(signal.SIGTERM, handle_sig)
signal.signal(signal.SIGINT, handle_sig)

with open(input_nul, "rb") as stdin_f:
    proc = subprocess.Popen(
        ["xargs", "-0", "-P", parallel, "-n", "1", "bash", "-c", worker_cmd, "_"],
        stdin=stdin_f,
        start_new_session=True,
    )

pgid = proc.pid
if terminating:
    if term_deadline is None:
        term_deadline = time.monotonic() + 1.5
    kill_group(pgid, signal.SIGTERM)

rc = None
while True:
    try:
        if terminating:
            assert term_deadline is not None
            remaining = term_deadline - time.monotonic()
            if remaining <= 0:
                send_sigkill(pgid)
                rc = proc.wait()
                break
            rc = proc.wait(timeout=min(0.1, remaining))
        else:
            rc = proc.wait(timeout=0.1)
        break
    except subprocess.TimeoutExpired:
        if terminating and term_deadline is not None and time.monotonic() >= term_deadline:
            send_sigkill(pgid)
            rc = proc.wait()
            break

if terminating:
    assert term_deadline is not None
    while not sigkill_sent and time.monotonic() < term_deadline and group_alive(pgid):
        time.sleep(0.05)
    if group_alive(pgid):
        send_sigkill(pgid)
        kill_deadline = time.monotonic() + 1.0
        while time.monotonic() < kill_deadline and group_alive(pgid):
            time.sleep(0.05)
    sys.exit(128 + (received_sig or signal.SIGTERM))

sys.exit(rc if rc is not None else 1)
PY
}

crane_stop_supervisor() {
  local pid="$1"
  if [[ -z "${pid}" ]]; then
    return 0
  fi
  kill -TERM "${pid}" 2>/dev/null || true
  wait "${pid}" 2>/dev/null || true
}

crane_mirror_export() {
  export CRANE_WORK_TMP CRANE_AUTH_STATE CRANE_DOCKER_CONFIG CRANE_AUTH_ENABLED CRANE_AUTH_GEN
  export CRANE_TOKEN_TTL CRANE_MAX_ATTEMPTS CRANE_RETRY_BASE_SEC
  export -f crane_auth_refresh crane_auth_ensure_fresh crane_is_valid_digest
  export -f crane_strip_request_urls crane_is_auth_error crane_is_not_found crane_is_transient_error
  export -f crane_run_inner crane_run crane_run_capture crane_digest_if_present
}
