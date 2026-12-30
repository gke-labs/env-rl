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
# Deploy / follow / tear down the Qwen3-1.7B verl agentic-RL recipe.
#
#   ./deploy.sh up      # fully-async disaggregated: trainer on one 8-GPU node, rollout engines on another
#                       # (job-fully-async.yaml = Ray head Job + worker Job + headless Service, run_fully_async.sh)
#   ./deploy.sh logs
#   ./deploy.sh down    # removes the Jobs, Service, ConfigMap, token Secret and the warm-pool environments
#
# Sandboxes are Agent Substrate environments: the cluster must already run Substrate and `ate-env-api`
# in namespace `ate-env` (see this repository's top-level README, "Quickstart").
#
# Environment (nothing cluster-specific is baked in):
#   KUBE_CONTEXT      kube context to use, or PROJECT_ID + ZONE + CLUSTER to derive gke_<project>_<zone>_<cluster>
#   GPU_POOL          optional node-pool label value to pin GPU pods to (default: any GPU node)
#   GPU_TOLERATIONS   optional extra NoSchedule taints on your GPU nodes, "key=value,key2=value2"
#   API_TLS           --api-tls mode of the `ate-env manifest` that deployed ate-env-api: podcert (default) or off. off
#                     drops https:// from the endpoint in tool_config.yaml and the trust bundle from both Jobs
#   SUBSTRATE_ENV_AUTH_TOKEN  optional bearer token for ate-env-api, forwarded to both pods through a Secret
#   KUBECTL_ATE       optional path to kubectl-ate (Substrate repo, `go build ./cmd/kubectl-ate`); `up`/`down` use it to
#                     delete warm-pool environments a killed worker left behind (actors named ENV_PREFIX-* in atespace
#                     ate-env; the tool deletes its own pool at process exit, so this is normally a no-op)
#   ENV_PREFIX        environment name prefix, must match env_prefix in tool_config.yaml (default verl-qwen3-1p7b)
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/../.." && pwd)"
if [ -z "${KUBE_CONTEXT:-}" ]; then
  : "${PROJECT_ID:?set KUBE_CONTEXT, or PROJECT_ID+ZONE+CLUSTER}"; : "${ZONE:?set ZONE}"; : "${CLUSTER:?set CLUSTER}"
  KUBE_CONTEXT="gke_${PROJECT_ID}_${ZONE}_${CLUSTER}"
fi
K="kubectl --context=$KUBE_CONTEXT"
JOB=verl-qwen3-1p7b-fully-async; JOB_YAML=job-fully-async.yaml; SERVICE="$JOB-head"
ENV_PREFIX="${ENV_PREFIX:-verl-qwen3-1p7b}"
API_TLS="${API_TLS:-podcert}"
case "$API_TLS" in podcert|off) ;; *) echo "API_TLS must be podcert or off (got '$API_TLS')" >&2; exit 2 ;; esac

render_job() {  # GPU placement and API_TLS knobs into the Job manifest
  local sel="" tol="" tls=""
  [ "$API_TLS" = off ] && tls='/# api-tls$/d'
  [ -n "${GPU_POOL:-}" ] && sel="cloud.google.com/gke-nodepool: ${GPU_POOL}"
  if [ -n "${GPU_TOLERATIONS:-}" ]; then
    local kv; for kv in ${GPU_TOLERATIONS//,/ }; do
      tol="${tol}${tol:+\n      }- {key: ${kv%%=*}, operator: Equal, value: \"${kv#*=}\", effect: NoSchedule}"
    done
  fi
  sed -e "s|__GPU_NODE_SELECTOR__|${sel}|" -e "s|__GPU_EXTRA_TOLERATIONS__|${tol}|" -e "$tls" "$HERE/$1"
}
render_tool_config() {  # the client rejects SUBSTRATE_ENV_TLS_* on a plaintext endpoint, so API_TLS switches both
  if [ "$API_TLS" = off ]; then sed -e 's|^\( *endpoint: "\)https://|\1|' "$HERE/tool_config.yaml"; else cat "$HERE/tool_config.yaml"; fi
}
purge_envs() {  # environments a killed rollout worker left behind (the tool deletes its pool at a clean exit)
  if [ -n "${KUBECTL_ATE:-}" ]; then
    # `kubectl-ate get actors` prints a table: ATESPACE NAME TEMPLATE STATE ...; column 2 is the actor name.
    for a in $("$KUBECTL_ATE" --context "$KUBE_CONTEXT" get actors -a ate-env 2>/dev/null | awk -v p="^$ENV_PREFIX-" 'NR>1 && $2 ~ p {print $2}'); do
      # Substrate v0.6.0 deletes a running actor directly; older releases need --any-state for that.
      "$KUBECTL_ATE" --context "$KUBE_CONTEXT" delete actor "$a" -a ate-env >/dev/null 2>&1 \
        || "$KUBECTL_ATE" --context "$KUBE_CONTEXT" delete actor "$a" -a ate-env --any-state >/dev/null 2>&1 \
        || echo "warning: could not delete environment $a"
    done
  else
    echo "note: set KUBECTL_ATE=<path to kubectl-ate> to delete leftover $ENV_PREFIX-* environments in atespace ate-env"
  fi
}
check_substrate() {
  $K -n ate-env get deploy ate-env-api >/dev/null 2>&1 || { echo "ate-env-api not found in namespace ate-env: install Substrate + ate-env first (top-level README, Quickstart)"; exit 1; }
  $K -n ate-env rollout status deploy/ate-env-api --timeout=120s
}
up_job() {
  local tmp; tmp=$(mktemp -d); trap 'rm -rf "$tmp"' RETURN
  tar --exclude='__pycache__' --exclude='*.pyc' -C "$REPO/clients/python" -czf "$tmp/ate-env-rl.tgz" pyproject.toml README.md src
  render_tool_config > "$tmp/tool_config.yaml"
  if [ -n "${SUBSTRATE_ENV_AUTH_TOKEN:-}" ]; then   # through stdin, so the token is not visible in ps
    printf '%s' "$SUBSTRATE_ENV_AUTH_TOKEN" | $K -n default create secret generic "$JOB-substrate-token" \
        --from-file=token=/dev/stdin --dry-run=client -o yaml | $K -n default apply -f -
  fi
  # Server-side: the client tarball makes the ConfigMap larger than the 256 KiB annotation of a client-side apply.
  $K -n default create configmap "$JOB" \
      --from-file=run_fully_async.sh="$HERE/run_fully_async.sh" \
      --from-file=tool_config.yaml="$tmp/tool_config.yaml" \
      --from-file=ate_env_tool.py="$HERE/ate_env_tool.py" \
      --from-file=ate-env-rl.tgz="$tmp/ate-env-rl.tgz" \
      --dry-run=client -o yaml | $K -n default apply --server-side --force-conflicts -f -
  render_job "$JOB_YAML" | $K -n default apply -f -
}
case "${1:-up}" in
  up)   check_substrate; purge_envs; up_job; echo "started $JOB; follow with: $0 logs" ;;
  logs) $K -n default logs -f "job/$JOB" ;;
  down)
    $K -n default delete job "$JOB" "$JOB-worker" --ignore-not-found --wait=true
    $K -n default delete service "$SERVICE" --ignore-not-found
    $K -n default delete configmap "$JOB" --ignore-not-found
    $K -n default delete secret "$JOB-substrate-token" --ignore-not-found
    purge_envs ;;
  *) echo "usage: $0 [up|logs|down]"; exit 2 ;;
esac
