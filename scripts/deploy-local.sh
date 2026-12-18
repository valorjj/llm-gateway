#!/usr/bin/env bash
# OrbStack 내장 k8s 에 로컬 배포. OrbStack 은 Docker 이미지 저장소를 k8s 와 공유한다.
# 사용: scripts/deploy-local.sh [local|vllm|load|load-fixed12|load-hpa|load-keda|load-score|load-score-slots]   (기본 local = 모의 서버만)
#   load*: 2단계 부하 구성(§15.1, 보정한 모의 지연). load-hpa · load-keda 는 addons.sh up 이 먼저 필요하다.
#   load-score · load-score-slots: 분배 비교 구성(수집기 포함, 워커 4 고정). ROUTING_MODE 만 다르다.
#   vllm: 진짜 vLLM(계층 1) + 모의 서버(계층 2). .env 의 VLLM_URL · VLLM_MODEL 로 Secret 을 만든다.
set -euo pipefail
cd "$(dirname "$0")/.."
CTX=orbstack
NS=llm-gateway
OVERLAY=${1:-local}
case "$OVERLAY" in local | vllm | load | load-fixed12 | load-hpa | load-keda | load-score | load-score-slots) ;; *) echo "usage: $0 [local|vllm|load|load-fixed12|load-hpa|load-keda|load-score|load-score-slots]" >&2; exit 2 ;; esac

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
# 같은 태그(llm-gateway:dev)로 다시 빌드한 이미지를 쓰게 우리 이미지의 Deployment 만 재시작한다.
# Redis 는 공식 이미지라 바뀌지 않고, 재시작하면 대기 중인 큐와 회로 상태가 지워진다(V2 에서 확인).
# Redis 매니페스트가 바뀌면 apply -k 가 알아서 새 파드를 만든다.
for d in mock-a mock-b mock-c gateway worker; do
  kubectl --context "$CTX" -n "$NS" rollout restart "deploy/$d"
done
# 수집기는 vllm · load-score* 구성에만 있다(ADR-065).
if kubectl --context "$CTX" -n "$NS" get deploy/collector >/dev/null 2>&1; then
  kubectl --context "$CTX" -n "$NS" rollout restart deploy/collector
  kubectl --context "$CTX" -n "$NS" rollout status deploy/collector --timeout=120s
fi
for d in redis mock-a mock-b mock-c gateway worker; do
  kubectl --context "$CTX" -n "$NS" rollout status "deploy/$d" --timeout=120s
done
