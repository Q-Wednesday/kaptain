#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
KIND_CLUSTER_NAME="${KIND_CLUSTER_NAME:-kind}"
NAMESPACE=kaptain-system
MANIFEST="$REPO_ROOT/config/dev/kaptain-kind.yaml"

up() {
  if ! kubectl -n "$NAMESPACE" get configmap kaptain-dev-aws-profile -o name >/dev/null; then
    echo 'Start Cloudemu first with ./kaptain-dev/dev.sh up in the cloudemu repository.' >&2
    return 1
  fi
  kubectl -n "$NAMESPACE" wait --for=condition=Available --timeout=120s \
    deployment/kaptain-dev-cloudemu deployment/kaptain-dev-bridge

  kubectl apply -f "$REPO_ROOT/config/crd/"
  rko --config "$REPO_ROOT/.rko.yaml" apply --repository kind.local \
    --kind-cluster "$KIND_CLUSTER_NAME" --jobs 1 -f "$MANIFEST"
  kubectl -n "$NAMESPACE" rollout status deployment/kaptain --timeout=120s
}

down() {
  kubectl delete --ignore-not-found -f "$MANIFEST"
}

case "${1:-up}" in
  help|-h|--help) echo 'Usage: hack/local-kind-dev.sh [up|down]'; exit 0 ;;
  up|down) ;;
  *) echo 'Usage: hack/local-kind-dev.sh [up|down]' >&2; exit 2 ;;
esac

# Both kubectl and RKO use the caller's current context.
if [[ "$(kubectl config view --minify -o jsonpath='{.clusters[0].name}')" != "kind-$KIND_CLUSTER_NAME" ]]; then
  echo "Select the kind-$KIND_CLUSTER_NAME cluster in your kubeconfig first." >&2
  exit 1
fi
"${1:-up}"
