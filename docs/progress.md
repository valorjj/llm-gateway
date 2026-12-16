# 진행 기록

최신 항목을 위에 둔다. 형식: `날짜 — 한 일 / 검증 결과 / 다음 할 일`.

## 2026-12-16 — T2 · T3 · T4 병렬 구현
- **한 일:** 서브 세션 셋을 병렬로 돌림(파일 겹침 없음, 테스트 Redis 하나를 키 접두사로 나눠 씀).
  - T2 `internal/mockllm` · `cmd/mockllm`: 모의 vLLM(결정적 응답, 지연·429·500, `/admin/fault` 부분 갱신, 끊김은 499).
  - T3 `internal/queue` · `internal/reply`: Stream 큐(NOGROUP 복구, 소유권 확인 하트비트, XAUTOCLAIM 회수, lag→XLEN 대체), 파드별 응답 List 분배기.
  - T4 `internal/slots` · `internal/breaker`: Lua 전역 슬롯(계층 우선·빈 슬롯 많은 쪽·Redis TIME 임대), 공유 회로 차단(window TTL).
- **메인 리뷰에서 고친 것(T3):** 해석 못 하는 항목이 PEL 에 영원히 남던 문제 → ACK+DEL 후 `ErrBadEntry`(회귀 테스트 추가). 분배기 `Ready()` 가 Redis 오류로 false 가 되던 것 → 루프가 도는지만 보도록(설계 §10 과 일치).
- **확인된 Redis 동작(설계 문서 반영):** 읽지 않은 항목 XDEL → lag nil(go-redis -1), XTRIM 으로는 nil 안 됨. XAUTOCLAIM 은 삭제 ID 를 스스로 치우고 전달 횟수는 안 돌려줌. go-redis BLPOP 은 ctx 취소에도 1초 블록을 마저 기다림.
- **검증 결과(메인 재실행, 진짜 Redis 7):** slots·breaker `-race -count=20` ok(경쟁 50→정확히 5), queue·reply `-race -count=3` ok, mockllm `-race -count=5` ok, 바이너리로 정상 응답·fault 후 500·지표 값 확인. 전체 `go vet ./...` · `go test -race ./...` 통과.
- **다음 할 일:** T5(워커) · T6(게이트웨이) 병렬.

## 2026-12-16 — T1 모듈 골격 · 공통 패키지
- **한 일:** Go 1.27.5 설치. T1 서브 세션(Sonnet)이 `go.mod`(go-redis v9.24.1 · client_golang v1.25.0), 세 바이너리 뼈대(설정 검증 · `/healthz` · `/metrics` · SIGTERM 종료), `internal/{config,openai,redistest}`, `scripts/test-redis.sh`, `.env.example` 을 만듦.
- **명세와 다른 점(메인 승인):** `redistest/deps_test.go` 로 `prometheus/testutil` 의 간접 의존성을 미리 고정(뒤 태스크가 `go.mod` 를 안 건드리게), `max_tokens ≤ 0` 도 400, `content` 는 문자열만(`// yagni:`), `config.Loader` 에 `NewLoaderFunc` · `Errorf` 추가.
- **검증 결과(메인 재실행):** `go build ./...` · `go vet ./...` 통과, `gofmt -l .` 무출력, `go mod tidy` 후 `go.mod`·`go.sum` 변화 없음, `go test -race ./...` 전부 ok, 진짜 Redis(16379)로 redistest 3개 PASS · 정리 후 키 0개. 바이너리: 필수 env 없음/잘못된 값 → exit 1(키 이름 출력), `/healthz` 200, `/metrics` 에 `go_goroutines`, SIGTERM → exit 0.
- **다음 할 일:** T2 · T3 · T4 병렬 시작.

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
