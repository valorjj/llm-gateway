#!/usr/bin/env bash
# 운영(모델 서버 PC 의 WSL k3s) 보조 스크립트. 설치 절차는 docs/architecture.md §17.
# 사용: scripts/prod.sh secret | restart | check | reach
#   secret   .env 의 VLLM_URL · VLLM_MODEL 로 네임스페이스(없으면 생성)와 Secret llm-gateway-vllm 을 만든다.
#            값은 화면 · 명령줄 인자로 내보내지 않는다. Secret 을 바꾼 뒤에는 restart 가 필요하다(env 는 시작할 때만 읽힌다).
#   restart  gateway · worker 를 rollout restart (Redis 는 건드리지 않는다)
#   check    파드 · Service · Argo 상태 요약 (값 출력 없음)
#   reach    일회용 파드에서 Secret 의 vLLM 주소 /v1/models 의 HTTP 코드만 출력 (ADR-080 첫 검증, 채팅 없음)
# 컨텍스트: 환경변수 KCTX (기본 default = k3s 의 기본 이름). 네임스페이스를 지우는 명령은 두지 않는다(ADR-085).
set -euo pipefail
cd "$(dirname "$0")/.."
CTX=${KCTX:-default}
NS=llm-gateway
CURL_IMAGE=curlimages/curl:8.11.1 # TODO(verify): 태그가 Docker Hub 에 있는지는 V6 에서 reach 가 처음 당길 때 확인된다
k() { kubectl --context "$CTX" "$@"; }

case "${1:-}" in
  secret)
    for key in VLLM_URL VLLM_MODEL; do
      grep -qE "^$key=.+" .env || { echo ".env 의 $key 이 비어 있거나 없다" >&2; exit 1; }
    done
    k apply -f deploy/base/namespace.yaml >/dev/null
    # .env 의 두 줄만 env 파일로 읽는다(ps 에 값이 보이지 않는다)
    k -n "$NS" create secret generic llm-gateway-vllm \
      --from-env-file=<(grep -E '^VLLM_(URL|MODEL)=' .env) \
      --dry-run=client -o yaml | k apply -f - >/dev/null
    echo "Secret llm-gateway-vllm 적용 완료(값은 출력하지 않음). 바뀐 값을 쓰려면: $0 restart"
    ;;
  restart)
    for d in gateway worker; do k -n "$NS" rollout restart "deploy/$d"; done
    for d in gateway worker; do k -n "$NS" rollout status "deploy/$d" --timeout=120s; done
    ;;
  check)
    # IP · 노드 이름은 출력하지 않는다(보고에 옮겨 적히지 않게, 공개 저장소 규칙).
    echo "== 파드"; k -n "$NS" get pods -o custom-columns=NAME:.metadata.name,READY:.status.containerStatuses[*].ready,STATUS:.status.phase,RESTARTS:.status.containerStatuses[*].restartCount
    echo "== Service"; k -n "$NS" get svc -o custom-columns=NAME:.metadata.name,TYPE:.spec.type,PORTS:.spec.ports[*].port
    echo "== Argo CD"; k -n argocd get application llm-gateway 2>&1 || echo "(Application 없음)"
    ;;
  reach)
    # Secret 의 주소를 파드 env 로 받아 파드 안에서 호출한다. 주소는 명령줄 인자에 쓰지 않고 출력하지 않는다.
    # 일회용 파드는 끝나면 지운다. -w 로 상태 코드만 남긴다(응답 본문은 버린다).
    name="reach-$$"
    trap 'k -n "$NS" delete pod "$name" --ignore-not-found --wait=false >/dev/null 2>&1 || true' EXIT
    overrides=$(cat <<JSON
{"spec":{"containers":[{"name":"reach","image":"$CURL_IMAGE","command":["sh","-c","curl -s -o /dev/null -m 10 -w '%{http_code}\\\\n' \\"\$VLLM_URL/v1/models\\""],"env":[{"name":"VLLM_URL","valueFrom":{"secretKeyRef":{"name":"llm-gateway-vllm","key":"VLLM_URL"}}}]}]}}
JSON
)
    code=$(k -n "$NS" run "$name" --image="$CURL_IMAGE" --restart=Never --rm -i --quiet --overrides="$overrides" 2>/dev/null | tr -d '[:space:]' | grep -oE '[0-9]{3}$' || true)
    echo "vLLM /v1/models HTTP ${code:-실패(파드가 안 떴거나 연결 불가)}"
    ;;
  *)
    echo "usage: $0 secret|restart|check|reach" >&2
    exit 2
    ;;
esac
