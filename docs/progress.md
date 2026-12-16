# 진행 기록

최신 항목을 위에 둔다. 형식: `날짜 — 한 일 / 검증 결과 / 다음 할 일`.

## 2026-12-16 — 저장소 시작 · 1단계 설계
- **한 일:**
  - 문서 틀(CLAUDE.md · README 자리표시 · LICENSE(MIT) · `.gitignore` · `docs/{plan,architecture,decisions,progress,active}.md`).
  - weather-chat 의 ADR-190 계열을 `decisions.md` 로 옮김. 새 결정 ADR-001~016(라이선스, net/http, Redis, Go 1.27, 동기 OpenAI API, 비스트리밍, Stream 큐, 전역 슬롯, 우선순위 폴백·회로 차단, Kustomize, go-redis, client_golang, 진짜 Redis 테스트, 파드별 응답 List, 단일 이미지, 워커 병목·백엔드 천장).
  - CLAUDE.md: 메인(Opus) 설계·검토, 서브(Sonnet) 실행, T/R/S/V/D 번호 규칙.
  - 1단계 설계(`architecture.md`)와 태스크 T1~T8 · V1 명세(`plan.md`).
  - R1 설계 리뷰 반영: 슬롯을 읽은 뒤 얻도록 바꿈(계층 우선·폴백 굶주림 해결), 소유권 확인 하트비트, 서버 생성 작업 id, 후보 없음 즉시 502, NOGROUP 복구, Redis maxmemory, 종료 순서·grace 수식, 회로 카운터 TTL, 명세의 모호·타이밍 의존 검증 정리, 병목 설계는 사용자 결정(ADR-016).
- **검증 결과:** 문서만. 민감어 검사(이메일·기기·회사 이름) 통과.
- **환경:** Go 미설치(T1 에서 설치), OrbStack k8s 비활성(T8 직전에 사용자 확인 후), helm·k6 미설치(2단계에서 필요 시), Docker 있음. 포트 18000 · 16379 · 18001 · 18101~18103 비어 있음.
- **다음 할 일:** Go 설치 → T1 서브 세션.
