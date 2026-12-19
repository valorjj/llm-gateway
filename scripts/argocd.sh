#!/usr/bin/env bash
# Argo CD 설치 · 삭제 · UI. 기본은 OrbStack 내장 k8s(Mac). 운영 PC 의 k3s 는 KCTX=default 로 지정한다. 공식 install.yaml 을 저장소에 고정해 둔 것을 쓴다(ADR-033).
# 사용: scripts/argocd.sh up | down | ui
#   up    Argo CD 설치(dex · notifications 0개) → 준비 대기 → Application 적용(main 의 gitops 오버레이 자동 동기화)
#   down  Application · 앱 네임스페이스를 먼저 지우고 argocd 네임스페이스, CRD 까지 지운다
#   ui    18443 으로 port-forward (Ctrl-C 로 종료). 초기 admin 비밀번호는 안내하는 명령으로 직접 얻는다
# 컨텍스트: 환경변수 KCTX (기본 orbstack). 운영 PC: KCTX=default scripts/argocd.sh up
#   down 은 앱 네임스페이스까지 지운다 — Mac 시연용이다. 운영 PC 에서는 쓰지 않는다(ADR-085).
# 켜져 있는 동안 selfHeal 이 deploy-local.sh 의 변경을 되돌린다. 부하 측정 · vLLM 때는 down 먼저.
set -euo pipefail
cd "$(dirname "$0")/.."
CTX=${KCTX:-orbstack}
APP_NS=llm-gateway
ADDON_DIR=deploy/addons/argocd
k() { kubectl --context "$CTX" "$@"; }

# 운영 PC 보호: down 은 앱 네임스페이스(Secret 포함)까지 지우므로 orbstack 이 아니면 거부한다(ADR-085).
if [ "${1:-}" = down ] && [ "$CTX" != orbstack ]; then
  echo "argocd.sh down 은 Mac(orbstack) 시연용이다. 컨텍스트 $CTX 에서는 쓰지 않는다." >&2
  exit 2
fi
case "${1:-}" in
  up)
    k create namespace argocd --dry-run=client -o yaml | k apply -f - >/dev/null
    # CRD 가 커서 client-side apply 의 annotation 한도를 넘으므로 server-side
    k apply --server-side --force-conflicts -k "$ADDON_DIR" >/dev/null
    k wait --for=condition=Established crd/applications.argoproj.io --timeout=120s
    for d in argocd-server argocd-repo-server argocd-redis; do
      k -n argocd rollout status "deploy/$d" --timeout=240s
    done
    k -n argocd rollout status statefulset/argocd-application-controller --timeout=240s
    k apply -f deploy/argocd/application.yaml
    echo "Application 적용 완료. 상태: kubectl --context $CTX -n argocd get application llm-gateway"
    ;;
  down)
    # Application 을 먼저 지워 selfHeal 이 앱을 다시 만들지 못하게 한 뒤 앱 네임스페이스를 지운다(finalizer 는 달지 않았다)
    k -n argocd delete application llm-gateway --ignore-not-found --timeout=120s || true
    k delete namespace "$APP_NS" --ignore-not-found --timeout=180s
    k delete namespace argocd --ignore-not-found --timeout=240s
    # 네임스페이스와 같이 사라지지 않는 클러스터 단위 리소스(CRD · ClusterRole)까지 지운다
    k delete -k "$ADDON_DIR" --ignore-not-found >/dev/null
    ;;
  ui)
    echo "UI: https://localhost:18443  (사용자 admin, 자체 서명 인증서라 경고가 뜬다)"
    echo "초기 비밀번호(화면에 찍히니 남에게 보이지 않게): "
    echo "  kubectl --context $CTX -n argocd get secret argocd-initial-admin-secret -o jsonpath='{.data.password}' | base64 -d; echo"
    exec kubectl --context "$CTX" -n argocd port-forward svc/argocd-server 18443:443
    ;;
  *)
    echo "usage: $0 up|down|ui" >&2
    exit 2
    ;;
esac
