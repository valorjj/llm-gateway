#!/usr/bin/env bash
# 부하 런 하나를 명령 하나로 (ADR-023 · 024, architecture §15.5). OrbStack 내장 k8s 전용.
# 사용: scripts/loadtest.sh <구성> <시나리오>
#   구성:     load | load-fixed12 | load-hpa | load-keda | load-score | load-score-slots (분배 비교, 수집기 포함 · 워커 4 고정)
#   시나리오: SMOKE(연습, 2 rps 1분) | L1 | L2 | L3 | L4 | L5 | STREAM(SSE, 6 → 12 rps 4분) | MIX(SSE 짧은 · 긴 70 : 30, 4 rps 5분)
# 순서: 앱 네임스페이스 삭제 → 구성 배포 → Ready · 소비자 그룹 · 확장 지표 확인 → 30s 안정 → k6 Job → 결과 저장 → 판정 쿼리.
# 결과: loadtest/results/<run_id>/{k6.log,summary.json,meta.json,workers.json,verdict.json} (git 제외)
# 선행: scripts/monitoring.sh up (관측), load-hpa · load-keda 는 scripts/addons.sh up (애드온).
set -euo pipefail
cd "$(dirname "$0")/.."
CTX=orbstack
NS=llm-gateway
MON=llm-gateway-mon
k() { kubectl --context "$CTX" "$@"; }
die() { echo "오류: $*" >&2; exit 1; }

CONFIG=${1:-}; SCEN=${2:-}
case "$CONFIG" in load | load-fixed12 | load-hpa | load-keda | load-score | load-score-slots) ;; *) echo "usage: $0 <load|load-fixed12|load-hpa|load-keda|load-score|load-score-slots> <SMOKE|L1|L2|L3|L4|L5|STREAM|MIX>" >&2; exit 2 ;; esac
case "$SCEN" in SMOKE | L1 | L2 | L3 | L4 | L5 | STREAM | MIX) ;; *) echo "usage: $0 <구성> <SMOKE|L1|L2|L3|L4|L5|STREAM|MIX>" >&2; exit 2 ;; esac

# --- 선행 조건 (없으면 안내하고 멈춘다) ---
k -n "$MON" get deploy/prometheus >/dev/null 2>&1 || die "관측 스택이 없다. 먼저: scripts/monitoring.sh up"
[ "$(k -n "$MON" get deploy/prometheus -o jsonpath='{.status.readyReplicas}')" = 1 ] || die "Prometheus 가 Ready 가 아니다: scripts/monitoring.sh up"
case "$CONFIG" in
  load-keda) k get crd scaledobjects.keda.sh >/dev/null 2>&1 || die "KEDA 가 없다. 먼저: scripts/addons.sh up" ;;
  load-hpa) k get apiservice v1beta1.metrics.k8s.io >/dev/null 2>&1 || die "metrics-server 가 없다. 먼저: scripts/addons.sh up" ;;
esac

RUN_ID=$(date -u +%Y%m%d-%H%M%S)-$CONFIG-$(echo "$SCEN" | tr 'A-Z' 'a-z')
OUT=loadtest/results/$RUN_ID
mkdir -p "$OUT"
echo "== run_id: $RUN_ID"

# --- ② 런 격리: 네임스페이스를 지우고 새로 올린다 ---
echo "== 네임스페이스 $NS 삭제"
k delete namespace "$NS" --ignore-not-found --wait=true --timeout=180s
scripts/deploy-local.sh "$CONFIG"

# 재시작으로 종료 중인 옛 파드가 있을 수 있어 pod 가 아니라 Deployment 로 본다(deploy-local.sh 가 rollout status 까지 기다림)
k -n "$NS" wait --for=condition=Available deploy --all --timeout=180s
echo "== 소비자 그룹 확인"
for i in $(seq 1 30); do
  if k -n "$NS" exec deploy/redis -- redis-cli XINFO GROUPS llmgw:jobs 2>/dev/null | grep -qx workers; then break; fi
  [ "$i" = 30 ] && die "소비자 그룹 workers 가 생기지 않았다"
  sleep 2
done
k -n "$NS" exec deploy/redis -- redis-cli XLEN llmgw:jobs | grep -qx 0 || die "시작 때 큐가 비어 있지 않다(XLEN != 0)"

case "$CONFIG" in
  load-keda | load-hpa)
    HPA=worker; [ "$CONFIG" = load-keda ] && HPA=keda-hpa-worker
    echo "== HPA $HPA 지표 확인"
    for i in $(seq 1 60); do
      cur=$(k -n "$NS" get hpa "$HPA" -o jsonpath='{.status.currentMetrics}' 2>/dev/null || true)
      # 값이 실제로 있어야 한다(지표가 아직 없으면 [{"type":""}] 처럼 비어 나온다)
      if echo "$cur" | grep -qE '"(averageUtilization|averageValue)"'; then break; fi
      [ "$i" = 60 ] && die "HPA $HPA 의 지표가 <unknown> 이다: $cur"
      sleep 3
    done
    echo "$cur"
    ;;
  *) [ -z "$(k -n "$NS" get hpa -o name)" ] || die "고정 구성인데 HPA 가 남아 있다" ;;
esac
echo "== 30s 안정 대기"
sleep 30

# --- ③ k6 Job ---
CORES=$(k get node -o jsonpath='{.items[0].status.capacity.cpu}')
IMAGES=$(k -n "$NS" get deploy -o jsonpath='{range .items[*]}{.metadata.name}={.spec.template.spec.containers[0].image}{"\n"}{end}' | tr '\n' ' ')
JOB_CREATED=$(date -u +%s)
k kustomize deploy/loadtest | sed -e "s/__RUN_ID__/$RUN_ID/g" -e "s/__SCENARIO__/$SCEN/g" | k apply -f -
echo "== k6 Job 실행 (완료까지 대기)"
POD=
for i in $(seq 1 60); do
  POD=$(k -n "$NS" get pod -l job-name=k6 -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)
  [ -n "$POD" ] && break
  sleep 2
done
[ -n "$POD" ] || die "k6 파드가 생기지 않았다"
# 시나리오 길이 + 여유. Job 이 끝나는 것(Complete 또는 Failed)을 기다린다.
case "$SCEN" in SMOKE) DUR=60 ;; L1) DUR=900 ;; L2) DUR=780 ;; L3) DUR=180 ;; L4) DUR=360 ;; L5) DUR=1200 ;; STREAM) DUR=240 ;; MIX) DUR=300 ;; esac
deadline=$(( $(date +%s) + DUR + 240 ))
while :; do
  st=$(k -n "$NS" get job k6 -o jsonpath='{.status.succeeded}/{.status.failed}')
  case "$st" in 1/* ) break ;; */1 ) break ;; esac
  [ "$(date +%s)" -gt "$deadline" ] && die "k6 Job 이 제때 끝나지 않았다"
  sleep 5
done
JOB_RESULT=$([ "${st%%/*}" = 1 ] && echo succeeded || echo failed)

# --- ④ 로그 · 요약 · 워커 파드 Ready 시각(삭제 전에 모은다) ---
k -n "$NS" logs "$POD" > "$OUT/k6.log" 2>&1 || true
grep '^LLMGW_SUMMARY ' "$OUT/k6.log" | tail -1 | sed 's/^LLMGW_SUMMARY //' > "$OUT/summary.json" || true
[ -s "$OUT/summary.json" ] || die "k6 요약이 로그에 없다 ($OUT/k6.log 확인, Job: $JOB_RESULT)"
k -n "$NS" get pod -l app=worker -o json | jq '[.items[] | {pod: .metadata.name, created_epoch: (.metadata.creationTimestamp | fromdateiso8601),
  ready_epoch: ((.status.conditions // [] | map(select(.type=="Ready" and .status=="True")) | .[0].lastTransitionTime) // null | if . then fromdateiso8601 else null end)}]' > "$OUT/workers.json"

# k6 가 찍은 시작 시각(setup)이 있으면 그것을, 없으면 Job 생성 시각을 쓴다
K6_START_MS=$(grep -o 'LLMGW_START [0-9]*' "$OUT/k6.log" | head -1 | awk '{print $2}' || true)
K6_START=$(( ${K6_START_MS:-$((JOB_CREATED * 1000))} / 1000 ))
END_MS=$(jq -r .end_epoch_ms "$OUT/summary.json")
jq -n --arg run_id "$RUN_ID" --arg config "$CONFIG" --arg scenario "$SCEN" --arg images "$IMAGES" --arg job "$JOB_RESULT" \
  --argjson start "$K6_START" --argjson end "$((END_MS / 1000))" --argjson cores "$CORES" \
  '{run_id:$run_id, config:$config, scenario:$scenario, k6_start_epoch:$start, k6_end_epoch:$end,
    k6_start_utc:($start|todate), k6_end_utc:($end|todate), node_cores:$cores, job_result:$job, images:$images}' > "$OUT/meta.json"

# --- ⑥ 판정 쿼리: 스크랩 지연(5s)을 기다린 뒤 Prometheus 에 port-forward 로 붙는다 ---
echo "== 판정 쿼리 (스크랩 대기 12s)"
sleep 12
PORT=19190
k -n "$MON" port-forward svc/prometheus "$PORT:9090" >/dev/null 2>&1 &
PF=$!
trap 'kill $PF 2>/dev/null || true' EXIT
for i in $(seq 1 20); do curl -sf "http://127.0.0.1:$PORT/-/ready" >/dev/null && break; sleep 1; done
python3 -I scripts/verdict.py "http://127.0.0.1:$PORT" "$OUT" "$CORES"
echo "== 끝: $OUT (Job: $JOB_RESULT)"
jq -c '{responses, dropped_iterations, latency_200_ms}' "$OUT/summary.json"
