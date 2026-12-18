# 진행 중 작업 · 서브 세션 번호

## 다음 번호
세션을 시작할 때 아래 번호를 쓰고, **같은 편집으로 하나 올린다.**

| 머리글자 | 목적 | 다음 번호 |
| --- | --- | --- |
| T | 구현 | T24 |
| R | 독립 리뷰 | R5 |
| S | 조사 | S2 |
| V | 검증 | V5 |
| D | 문서 | D2 |

## 선점 (작업 중인 세션과 건드리는 경로)
고치기 전에 한 줄 추가하고, 끝나면 지운다. 다른 세션이 선점한 경로는 건드리지 않는다.

| 세션 | 태스크 | 경로 | 시작 |
| --- | --- | --- | --- |
| T21 | 모의 서버 대기열 · vLLM 지표 | `internal/mockllm`, `cmd/mockllm` | 2026-12-18 |
| T22 | 수집기 | `cmd/collector`, `internal/collector`, `internal/slots/store.*`, `internal/backend` | 2026-12-18 |
| T23 | 점수 선택 · 워커 설정 | `internal/slots/{acquire.lua,slots.go,slots_test.go}`, `internal/worker`, `cmd/worker` | 2026-12-18 |
