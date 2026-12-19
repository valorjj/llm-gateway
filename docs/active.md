# 진행 중 작업 · 서브 세션 번호

## 다음 번호
세션을 시작할 때 아래 번호를 쓰고, **같은 편집으로 하나 올린다.**

| 머리글자 | 목적 | 다음 번호 |
| --- | --- | --- |
| T | 구현 | T28 |
| R | 독립 리뷰 | R6 |
| S | 조사 | S2 |
| V | 검증 | V6 |
| D | 문서 | D2 |

## 선점 (작업 중인 세션과 건드리는 경로)
고치기 전에 한 줄 추가하고, 끝나면 지운다. 다른 세션이 선점한 경로는 건드리지 않는다.

| 세션 | 태스크 | 경로 | 시작 |
| --- | --- | --- | --- |
| T26 | 게이트웨이 지표 포트 · 마감 헤더 | internal/gateway · cmd/gateway · deploy/base/gateway.yaml · deploy/monitoring/config/prometheus.yml · docs/architecture.md | 2026-12-19 |
| T27 | 모의 서버 컴포넌트화 | deploy/base/kustomization.yaml · deploy/base/mock.yaml · deploy/components/mock-backends · deploy/overlays/(local 등, gitops 제외) | 2026-12-19 |
