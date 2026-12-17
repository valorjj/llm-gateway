#!/usr/bin/env bash
# OrbStack 내장 k8s 에 로컬 배포. OrbStack 은 Docker 이미지 저장소를 k8s 와 공유한다.
# 사용: scripts/deploy-local.sh [local|vllm]   (기본 local = 모의 서버만, 부하용)
#   vllm: 진짜 vLLM(계층 1) + 모의 서버(계층 2). .env 의 VLLM_URL · VLLM_MODEL 로 Secret 을 만든다.
set -euo pipefail
cd "$(dirname "$0")/.."
CTX=orbstack
NS=llm-gateway
OVERLAY=${1:-local}
case "$OVERLAY" in local | vllm) ;; *) echo "usage: $0 [local|vllm]" >&2; exit 2 ;; esac

docker build -t llm-gateway:dev .
# 네임스페이스가 먼저 있어야 서버 쪽 검증이 통과한다
kubectl --context "$CTX" apply -f deploy/base/namespace.yaml

if [ "$OVERLAY" = vllm ]; then
  # 값은 출력하지 않고, 명령줄 인자(ps 에 보임)로도 넘기지 않는다. .env 의 두 줄만 env 파일로 읽는다.
  for k in VLLM_URL VLLM_MODEL; do
    grep -qE "^$k=.+" .env || { echo ".env 의 $k 이 비어 있거나 없다" >&2; exit 1; }
  done
  kubectl --context "$CTX" -n "$NS" create secret generic llm-gateway-vllm \
    --from-env-file=<(grep -E '^VLLM_(URL|MODEL)=' .env) \
    --dry-run=client -o yaml | kubectl --context "$CTX" apply -f - >/dev/null
fi

kubectl --context "$CTX" apply -k "deploy/overlays/$OVERLAY"
for d in redis mock-a mock-b mock-c gateway worker; do
  kubectl --context "$CTX" -n "$NS" rollout restart "deploy/$d"
done
for d in redis mock-a mock-b mock-c gateway worker; do
  kubectl --context "$CTX" -n "$NS" rollout status "deploy/$d" --timeout=120s
done
