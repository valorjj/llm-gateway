#!/usr/bin/env bash
# 확장 장치(KEDA · metrics-server) 설치 · 삭제. OrbStack 내장 k8s 전용. 공식 릴리스 YAML 을 저장소에 고정해 둔 것을 쓴다(ADR-022).
# 사용: scripts/addons.sh up | down
#   up    KEDA(server-side apply, CRD 가 크다) · metrics-server 적용 → CRD · Deployment · APIService Ready 까지 대기
#   down  둘 다 삭제 (KEDA CRD 를 지우면 남은 ScaledObject 도 같이 사라진다)
set -euo pipefail
cd "$(dirname "$0")/.."
CTX=orbstack
KEDA_VER=v2.21.2
MS_VER=v0.9.1
KEDA_YAML=deploy/addons/keda/$KEDA_VER.yaml
MS_DIR=deploy/addons/metrics-server   # kustomization.yaml 이 있으면 그것을, 없으면 원본 YAML 을 그대로 쓴다
k() { kubectl --context "$CTX" "$@"; }

ms_apply() {
  if [ -f "$MS_DIR/kustomization.yaml" ]; then k apply -k "$MS_DIR"; else k apply -f "$MS_DIR/$MS_VER.yaml"; fi
}
ms_delete() {
  if [ -f "$MS_DIR/kustomization.yaml" ]; then k delete -k "$MS_DIR" --ignore-not-found; else k delete -f "$MS_DIR/$MS_VER.yaml" --ignore-not-found; fi
}

case "${1:-}" in
  up)
    k apply --server-side --force-conflicts -f "$KEDA_YAML" >/dev/null
    k wait --for=condition=Established crd/scaledobjects.keda.sh --timeout=120s
    for d in keda-operator keda-metrics-apiserver keda-admission; do
      k -n keda rollout status "deploy/$d" --timeout=180s
    done
    ms_apply
    k -n kube-system rollout status deploy/metrics-server --timeout=180s
    k wait --for=condition=Available apiservice/v1beta1.metrics.k8s.io --timeout=120s
    k wait --for=condition=Available apiservice/v1beta1.external.metrics.k8s.io --timeout=120s
    ;;
  down)
    ms_delete
    k delete -f "$KEDA_YAML" --ignore-not-found
    ;;
  *)
    echo "usage: $0 up|down" >&2
    exit 2
    ;;
esac
