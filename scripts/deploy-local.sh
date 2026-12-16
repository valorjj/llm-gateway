#!/usr/bin/env bash
# OrbStack 내장 k8s 에 로컬 배포. OrbStack 은 Docker 이미지 저장소를 k8s 와 공유한다.
set -euo pipefail
cd "$(dirname "$0")/.."
CTX=orbstack
NS=llm-gateway

docker build -t llm-gateway:dev .
# 네임스페이스가 먼저 있어야 서버 쪽 검증이 통과한다
kubectl --context "$CTX" apply -f deploy/base/namespace.yaml
kubectl --context "$CTX" apply -k deploy/overlays/local
for d in redis mock-a mock-b mock-c gateway worker; do
  kubectl --context "$CTX" -n "$NS" rollout restart "deploy/$d"
done
for d in redis mock-a mock-b mock-c gateway worker; do
  kubectl --context "$CTX" -n "$NS" rollout status "deploy/$d" --timeout=120s
done
