#!/usr/bin/env bash
#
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

# How the loader Jobs of run-in-cluster.sh and run-r2e-swebench.sh reach
# ate-env-api in the cluster. Sourced by both.
#
# API_TLS names the --api-tls of the `ate-env manifest` that deployed
# ate-env-api. With podcert (the default, as in the manifest) the loader dials
# https://<service>.<namespace>.svc:7777, the name on the servicedns
# certificate, and trusts the servicedns ClusterTrustBundle, which the Job
# projects at API_TLS_CA_FILE. With off it dials the same address in
# plaintext, and the Job mounts no bundle. The manifest's secret mode has a CA
# of its own, which the scripts do not mount.

# shellcheck disable=SC2034 # read by the scripts that source this file
API_TLS_CA_FILE=/run/servicedns-ca/trust-bundle.pem

# api_tls_check fails with a message unless $1 is podcert or off.
api_tls_check() {
  case "$1" in
    podcert|off) ;;
    *)
      echo "API_TLS must be podcert or off (got '$1')" >&2
      return 2
      ;;
  esac
}

# api_endpoint prints the address of the Service $1 in the namespace $2 for
# the API_TLS mode $3.
api_endpoint() {
  local scheme=""
  if [[ "$3" == "podcert" ]]; then
    scheme="https://"
  fi
  printf '%s%s.%s.svc:7777\n' "${scheme}" "$1" "$2"
}

# api_tls_volume prints the Job's volume of the servicedns trust bundle, the
# projection `ate-env manifest` gives ate-env-api, indented for an item of
# spec.template.spec.volumes.
api_tls_volume() {
  cat <<'EOF'
        - name: servicedns-ca
          projected:
            sources:
              - clusterTrustBundle:
                  signerName: servicedns.podcert.ate.dev/identity
                  labelSelector:
                    matchLabels:
                      podcert.ate.dev/canarying: live
                  path: trust-bundle.pem
EOF
}

# api_tls_mount prints the loader container's mount of that volume at the
# directory of API_TLS_CA_FILE, indented for an item of volumeMounts.
api_tls_mount() {
  cat <<'EOF'
            - name: servicedns-ca
              mountPath: /run/servicedns-ca
              readOnly: true
EOF
}
