#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
KIND_CLUSTER_NAME="${KIND_CLUSTER_NAME:-kind}"
NAMESPACE=kaptain-system
MANIFEST="$REPO_ROOT/config/dev/kaptain-kind.yaml"
WEBHOOK="$REPO_ROOT/config/dev/kaptain-webhook.yaml"

require_kind_context() {
  if [[ "$(kubectl config current-context)" != "kind-$KIND_CLUSTER_NAME" ]]; then
    echo "Select the kind-$KIND_CLUSTER_NAME context before managing Kaptain." >&2
    return 1
  fi
}

install_webhook() (
  local dns="kaptain-webhook.$NAMESPACE.svc" tmp ca
  ca=$(kubectl -n "$NAMESPACE" get secret kaptain-webhook-tls --ignore-not-found \
    -o jsonpath='{.data.tls\.crt}')
  if [[ -z "$ca" ]]; then
    tmp=$(mktemp -d)
    trap 'rm -r "$tmp"' EXIT
    openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 365 \
      -subj "/CN=$dns" -addext "subjectAltName=DNS:$dns" \
      -keyout "$tmp/tls.key" -out "$tmp/tls.crt"
    kubectl -n "$NAMESPACE" create secret tls kaptain-webhook-tls \
      --cert="$tmp/tls.crt" --key="$tmp/tls.key"
    kubectl -n "$NAMESPACE" label secret kaptain-webhook-tls kaptain.sh/dev-webhook=true
    ca=$(openssl base64 -A -in "$tmp/tls.crt")
  fi
  sed "s|CA_BUNDLE|$ca|" "$WEBHOOK" | kubectl apply -f -
)

up() {
  require_kind_context
  if ! kubectl -n "$NAMESPACE" get configmap kaptain-dev-aws-profile -o name >/dev/null; then
    echo 'Start Cloudemu first with ./kaptain-dev/dev.sh up in the cloudemu repository.' >&2
    return 1
  fi

  kubectl apply -f "$REPO_ROOT/config/crd/"
  install_webhook
  rko --config "$REPO_ROOT/.rko.yaml" apply --repository kind.local \
    --kind-cluster "$KIND_CLUSTER_NAME" --jobs 1 -f "$MANIFEST"
  kubectl -n "$NAMESPACE" rollout status deployment/kaptain --timeout=120s
}

down() {
  require_kind_context
  kubectl delete mutatingwebhookconfiguration kaptain-node-cpu --ignore-not-found
  kubectl -n "$NAMESPACE" delete service kaptain-webhook --ignore-not-found
  kubectl -n "$NAMESPACE" delete secret -l kaptain.sh/dev-webhook=true
  kubectl delete --ignore-not-found -f "$MANIFEST"
}

case "${1:-up}" in
  up) up ;;
  down) down ;;
  help|-h|--help) echo 'Usage: hack/local-kind-dev.sh [up|down]' ;;
  *) echo 'Usage: hack/local-kind-dev.sh [up|down]' >&2; exit 2 ;;
esac
