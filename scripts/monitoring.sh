#!/usr/bin/env bash
# 관측 스택(Prometheus · Grafana) 설치 · 삭제 · 접속. OrbStack 내장 k8s 전용.
# 사용: scripts/monitoring.sh up | down | forward
#   up      Grafana 관리자 비밀번호 Secret 을 (없을 때만) 무작위로 만들고 deploy/monitoring 을 적용, 파드 Ready 까지 대기
#   down    네임스페이스 llm-gateway-mon 삭제
#   forward Prometheus 19090 · Grafana 13000 port-forward (Ctrl-C 로 끝내면 같이 정리)
set -euo pipefail
cd "$(dirname "$0")/.."
CTX=orbstack
NS=llm-gateway-mon
k() { kubectl --context "$CTX" "$@"; }

case "${1:-}" in
  up)
    k apply -f deploy/monitoring/namespace.yaml >/dev/null
    if k -n "$NS" get secret grafana-admin >/dev/null 2>&1; then
      echo "Secret grafana-admin 이미 있음 — 그대로 둔다"
    else
      # 값은 출력하지 않고 명령줄 인자로도 넘기지 않는다(env 파일을 프로세스 치환으로 읽음).
      k -n "$NS" create secret generic grafana-admin \
        --from-env-file=<(printf 'password=%s\n' "$(openssl rand -hex 16)") \
        --dry-run=client -o yaml | k apply -f - >/dev/null
      echo "Secret grafana-admin 생성"
    fi
    k apply -k deploy/monitoring
    k -n "$NS" rollout status deploy/prometheus --timeout=180s
    k -n "$NS" rollout status deploy/grafana --timeout=180s
    ;;
  down)
    k delete namespace "$NS" --ignore-not-found
    ;;
  forward)
    pids=()
    trap 'kill "${pids[@]}" 2>/dev/null || true' EXIT INT TERM
    k -n "$NS" port-forward svc/prometheus 19090:9090 >/dev/null & pids+=($!)
    k -n "$NS" port-forward svc/grafana 13000:3000 >/dev/null & pids+=($!)
    echo "Prometheus http://localhost:19090 · Grafana http://localhost:13000 (Ctrl-C 로 종료)"
    wait
    ;;
  *)
    echo "usage: $0 up|down|forward" >&2
    exit 2
    ;;
esac
