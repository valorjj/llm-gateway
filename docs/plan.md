# 계획

> 기간 4주(2026-12-16 ~ 2027-01-13 무렵). "하나를 해도, 제대로 차근차근." 태스크 명세는 서브 세션(Sonnet)이 이 문서와 [architecture.md](architecture.md)만 보고 실행할 수 있게 쓴다. 결정은 [decisions.md](decisions.md).

## 단계와 평가 축

평가 축(국내 백엔드·풀스택 공통): ① 대용량 트래픽 ② CI/CD 와 k8s ③ vLLM ④ 하네스 ⑤ 테스트와 검증 설계 ⑥ 답변 품질 일관성.

| 단계 | 기간 | 산출물 | 보여 주는 축 |
| --- | --- | --- | --- |
| 1 | ~12-23 | 게이트웨이 · 워커 · 모의 백엔드, OrbStack k8s 배포, 폴백·회로 차단·죽은 워커 회수가 클러스터에서 동작 | ① 큐·수용 제어·전역 슬롯·연결 수 고정 ② k8s 매니페스트·프로브·우아한 종료 ③ OpenAI(vLLM) 호환 API ⑤ 진짜 Redis 통합 테스트·끝-끝 시나리오 |
| 1.5 | ~12-19 | 진짜 vLLM 을 모델 서버 PC 에서 연결(ADR-018), 폴백 경계 확인 | ③ 진짜 vLLM ④ 모의↔진짜를 같은 인터페이스로 |
| 2 | ~12-30 | Prometheus·Grafana, KEDA 로 lag 기준 워커 확장(최대 12, ADR-016), k6 부하 시나리오와 결과 그래프·숫자, CPU HPA 가 안 맞는 근거 | ① 실제 부하 숫자(p95·처리량·거절률) ② 오토스케일 ⑤ 측정 설계 |
| 3 | ~01-06 | GitHub Actions CI(테스트·이미지), Argo CD GitOps 자동 배포, 소개 README | ② CD ③ 진짜 vLLM ④ 하네스(모의↔진짜를 같은 인터페이스로) ⑥ 같은 입력에 대한 응답 형식 일관성 |
| 여유 | ~01-13 | 밀린 것, 스트리밍 여부 재결정(ADR-006), 회고 | — |

## 1단계 태스크

### 순서와 병렬

```
준비(메인) → T1 ─┬─ T2 mockllm ─────────────────────┐
                 ├─ T3 queue · reply ──┬─ T6 gateway ─┤
                 └─ T4 slots · breaker ┴─ T5 worker ──┴─ T7 e2e → T8 배포 → V1 클러스터 검증
```

- T2 · T3 · T4 는 파일이 겹치지 않아 병렬로 띄울 수 있다(T1 이 `go.mod` 의존성을 미리 넣어 두므로 `go.mod` · `go.sum` 도 건드리지 않는다). T5 · T6 도 병렬.
- 각 T 가 끝나면 메인이 검증 조건을 직접 다시 돌리고 커밋한다(CLAUDE.md 「세션 분담」).

### 공통 규칙 (모든 T 에 적용)

- **테스트용 Redis:** `scripts/test-redis.sh up` / `down`(T1 이 만든다. 내용은 `docker run --rm -d --name llmgw-test-redis -p 16379:6379 redis:7-alpine` 과 `docker stop`). 통합 테스트는 `TEST_REDIS_ADDR=localhost:16379` 일 때만 돈다(없으면 Skip). 여러 세션이 같은 컨테이너를 써도 키 접두사로 격리된다.
- **검증 범위:** 자기 패키지만 — `go test -race ./internal/<pkg>/...`, `go vet ./internal/<pkg>/...`, `gofmt -l internal/<pkg>`(출력 없음). 병렬 단계에서 `./...` 는 다른 세션의 반쯤 쓴 코드 때문에 깨지므로 쓰지 않는다. 전체(`go vet ./...`, `go test -race ./...`)는 메인이 커밋 직전에 돌린다.
- **시간:** 순수 Go 로직의 시간은 주입한 시계·채널로 결정적으로 만든다. Redis 가 시간을 재는 것(PX 만료, Lua 의 `TIME`, `XAUTOCLAIM` idle)은 주입할 수 없으므로 **짧은 값(수십~수백 ms) + `redistest.Eventually(t, 조건, 상한)` 폴링**으로 확인한다. 상한은 기대 시간의 10배 이상으로 넉넉히. `time.Sleep` 으로 "충분히 기다렸다고 가정"하지 않는다.
- **외부 패키지:** go-redis v9(ADR-011) · client_golang(ADR-012) 두 개뿐. 그 밖이 필요하면 쓰지 말고 메인에 보고한다.
- **지표:** 생성자에 `prometheus.Registerer` 를 받는다. 테스트는 `prometheus.NewRegistry()` 와 `testutil.ToFloat64` 로 값을 읽는다.

### 준비 (메인 세션)

- Go 1.27 설치: `brew install go` → `go version` 이 `go1.27.x` (ADR-004).
- OrbStack k8s 켜기는 T8 직전에 사용자에게 묻고 한다(시스템 설정 변경).

---

### T1 모듈 골격 · 공통 패키지

- **목표:** 빌드되는 세 바이너리 뼈대와 공통 도우미. 뒤 태스크들이 `go.mod` 를 건드리지 않아도 되게 한다.
- **만들 것:** `go.mod`(`module github.com/valorjj/llm-gateway`, `go 1.27`, go-redis v9 · client_golang 포함) · `go.sum`, `cmd/{gateway,worker,mockllm}/main.go`(설정 읽기 → `LISTEN_ADDR` 에 `/healthz` 와 `/metrics`(promhttp) → SIGTERM/SIGINT 로 `Shutdown`), `internal/config`, `internal/openai`, `internal/redistest`, `scripts/test-redis.sh`, `.env.example`(키 이름만, 값 없음).
- **건드리지 말 것:** `docs/` 의 결정 기록, `CLAUDE.md`.
- **입출력:**
  - `config`: `Loader` 가 `String(key, def)` · `Int` · `Float` · `Duration` · `Required(key)` 를 제공하고, 오류를 모아 `Err()` 하나로 돌려준다(빈 필수값·파싱 실패를 전부 모아 키 이름과 함께).
  - `openai`: `ChatRequest`(model · messages[role, content] · max_tokens · temperature · stream, **모르는 필드는 보존**해 백엔드로 그대로 넘김), `ChatResponse`, `ErrorBody`. `Validate(req, modelName) error` — 400 류(`ErrInvalid`)와 404 류(`ErrModelNotFound`)를 `errors.Is` 로 구분. `WriteError(w, status, type, msg)`.
  - `redistest`: `New(t) (*redis.Client, prefix string)` — `TEST_REDIS_ADDR` 없으면 `t.Skip`, 접두사 `test:{t.Name()}:{난수}:`, `t.Cleanup` 에서 그 접두사 키 삭제·연결 닫기. `Eventually(t, func() bool, timeout)`.
- **검증:**
  - `go build ./...` 성공. `go vet ./...` · `gofmt -l .` 무출력.
  - `go test -race ./internal/config/... ./internal/openai/...` 통과. 표 주도 사례 — config: 필수값 없음 → 오류에 키 이름, 잘못된 Duration, 여러 오류가 한 번에 모임. openai: 빈 messages, 잘못된 role, `stream:true` → `ErrInvalid`, 모르는 model → `ErrModelNotFound`, 모르는 필드가 직렬화 왕복에서 보존됨.
  - `TEST_REDIS_ADDR` 없이 `go test ./internal/redistest/...` → Skip, 있으면 PING 성공 · Cleanup 뒤 접두사 키 0개.
  - 세 바이너리를 각각 실행(필수 env 없으면 즉시 종료 코드 ≠ 0, 오류에 키 이름) / 넣으면 `/healthz` 200, `/metrics` 에 `go_goroutines`.
  - `go mod tidy` 를 돌려도 `go.mod` 가 바뀌지 않음.
- **범위 밖:** Redis 로직, 실제 핸들러, Dockerfile.

### T2 모의 vLLM 서버 `mockllm`

- **목표:** architecture.md §7 의 모의 서버.
- **만들 것:** `internal/mockllm/*`, `cmd/mockllm/main.go` 채우기.
- **입출력:** §7 의 엔드포인트와 `MOCK_*` 환경변수(§8). 응답은 OpenAI `chat.completion` 형식, `id` 는 `chatcmpl-mock-…`, `usage` 포함. 지연은 주입 가능한 대기 함수(`func(ctx, d) error`, 기본은 타이머)로 기다린다.
- **검증 (`go test -race ./internal/mockllm/...`, `httptest`):**
  - 정상 요청 → 200, 형식 필드 모두 있음. 같은 입력 두 번 → 같은 `content`.
  - `max_tokens=3` → `usage.completion_tokens ≤ 3`.
  - 동시 한도 2: 대기 함수를 채널로 붙잡아 요청 2개를 처리 중으로 고정 → 세 번째 429 → 하나를 풀면 다음 요청 200.
  - `fail_rate=1` → 500. `PUT /admin/fault` 로 0 → 200. 잘못된 fault JSON → 400.
  - 클라이언트 ctx 취소 → 핸들러가 바로 끝나고 inflight 게이지 0.
  - 지연 계산 함수: 시드 고정 → 같은 값, 지터 범위 안.
  - `llmgw_mock_requests_total{code="429"}` 등 지표 값이 위 사례와 일치.
- **범위 밖:** 스트리밍, 토크나이저 정확도.

### T3 큐 · 응답 전달 (`internal/queue`, `internal/reply`)

- **목표:** architecture.md §3.1 · §3.3 · §3.4(회수 프리미티브) · §3.5 · §4.
- **만들 것:** `internal/queue/*`(하트비트 Lua 는 `//go:embed`), `internal/reply/*` + 테스트.
- **입출력:**
  - `type Job struct{ ID, ReplyTo string; DeadlineMS, EnqueuedMS int64; Body []byte }`
  - `type Delivery struct{ StreamID string; Job Job; Deliveries int64 }`
  - `queue.New(rdb, prefix)`: `EnsureGroup(ctx)` · `Enqueue(ctx, Job) error` · `Read(ctx, consumer, block) (*Delivery, error)`(없으면 nil, `NOGROUP` 이면 EnsureGroup 후 재시도) · `Done(ctx, d)`(XACK+XDEL) · `Heartbeat(ctx, consumer, d) (owned bool, err)`(§3.2-3 의 소유권 확인 Lua) · `Reclaim(ctx, consumer, minIdle) (*Delivery, error)`(COUNT 1, 삭제된 ID 는 XACK 으로 치움, `NOGROUP` 복구) · `Lag(ctx) (int64, error)`(nil 이면 XLEN) · `DeleteConsumer(ctx, consumer) (deleted bool, err)`(PEL 이 비었을 때만).
  - `type Reply struct{ ID string; Status int; Body []byte; Backend string; Attempts int }`
  - `reply.Push(ctx, rdb, prefix, pod string, r Reply, ttl)` · `reply.NewDispatcher(rdb, prefix, pod, reg prometheus.Registerer)` → `Register(id) (<-chan Reply, cancel func())` · `Run(ctx) error` · `Ready() bool`.
- **검증 (`TEST_REDIS_ADDR` 필요):**
  - Enqueue 3 → Lag 3 → Read 1 → Lag 2 → Done → XLEN 2.
  - **Lag 와 XDEL:** Enqueue 3 → Read 3 → 가운데 것만 Done → Lag 0 → Enqueue 1 → Lag 1 (XDEL 이 lag 를 망가뜨리지 않음).
  - Lag 가 nil 일 때 XLEN 으로 대체되는 경로(`XTRIM` 으로 읽지 않은 항목을 잘라 nil 을 만들고 확인. Redis 가 nil 을 주지 않으면 그 사실을 보고에 적고 대체 함수를 단위 테스트로만 확인).
  - EnsureGroup 두 번 → 오류 없음. 그룹을 `XGROUP DESTROY` 한 뒤 Read → 자동 복구되어 성공.
  - 그룹보다 먼저 Enqueue 한 작업도 EnsureGroup 뒤 Read 로 읽힘(시작 ID 0).
  - **회수:** A 가 Read 하고 Done 안 함 → minIdle 100ms 로 B 의 Reclaim 이 Eventually 가져감, Deliveries 2.
  - **하트비트 소유권:** A 가 50ms 마다 Heartbeat 하는 동안 B 의 Reclaim(minIdle 200ms)은 1초 동안 계속 nil. A 의 Heartbeat 를 멈추면 B 가 가져감 → 그 뒤 A 의 Heartbeat 는 `owned=false` 이고 소유자는 여전히 B(`XPENDING` 으로 확인).
  - Reclaim 이 삭제된 ID 를 만나면(PEL 에 있는데 XDEL 된 항목) nil 을 돌려주고 PEL 에서 사라짐.
  - DeleteConsumer: PEL 이 있으면 false, 비면 true.
  - **Dispatcher:** 두 id 등록 → 역순 Push → 각자 자기 응답. 등록 안 된 id → orphan +1, 막히지 않음. 같은 id 두 번 → 첫 번째만 전달, 두 번째는 orphan. cancel 뒤 Push → orphan. Run ctx 취소 → 3초 안에 반환(go-redis 가 ctx 취소로 BLPOP 을 끊지만 1초 블록이 겹칠 수 있어 여유). List 에 TTL > 0. Run 전 `Ready()=false`, 후 `true`.
  - 동시성: 고루틴 100개가 Register/Push 를 섞어도 `-race` 깨끗, 전부 자기 응답 수신.
- **범위 밖:** 슬롯 · 회로 차단 · HTTP · 처리 루프.

### T4 전역 슬롯 · 회로 차단 (`internal/slots`, `internal/breaker`)

- **목표:** architecture.md §5 · §6 의 Lua 슬롯과 공유 회로 차단.
- **만들 것:** `internal/slots/*`(Lua 는 `//go:embed`), `internal/breaker/*` + 테스트.
- **입출력:**
  - `type Candidate struct{ Name string; Tier, Limit int }`
  - `slots.New(rdb, prefix, lease)`: `HasCapacity(ctx, []Candidate) (bool, error)` · `Acquire(ctx, []Candidate) (name, token string, ok bool, err error)`(토큰은 패키지가 난수로 만든다) · `Release(ctx, name, token) error`.
  - `breaker.New(rdb, prefix, failures int, openFor, window time.Duration)`: `Fail(ctx, name) (opened bool, err)` · `Success(ctx, name) error` · `Open(ctx, names []string) (map[string]bool, error)`.
- **검증 (`TEST_REDIS_ADDR` 필요):**
  - 계층: A(계층1, 한도1) · B(계층2, 한도2) → Acquire 1번째 A, 2·3번째 B, 4번째 ok=false. A Release → 다음은 다시 A.
  - 같은 계층에선 빈 슬롯이 많은 쪽: B(한도3, 1 사용) · C(한도3, 0 사용) → C. 동점이면 인자 순서.
  - HasCapacity: 모두 차면 false, 하나라도 비면 true, **호출해도 슬롯 수가 변하지 않음**(ZCARD 그대로).
  - 임대 만료: lease 100ms 로 얻고 Release 안 함 → Eventually 다시 얻어짐. HasCapacity 도 만료를 반영.
  - **경쟁:** 고루틴 50개가 한도 5 인 백엔드에 동시에 Acquire → 정확히 5개만 ok. 전역 한도의 핵심 증거.
  - 빈 후보 → ok=false · false, 오류 없음.
  - Breaker: failures=3 → Fail 2번 opened=false, 3번째 true → Open 에 true → openFor 100ms 뒤 Eventually false. 중간 Success → 다시 3번 필요. window 100ms: Fail 2번 → window 지남 → Fail 1번으로는 안 열림.
- **범위 밖:** 처리 루프, 백엔드 호출.

### T5 백엔드 · 워커 (`internal/backend`, `internal/worker`, `cmd/worker`)

- **선행:** T3 · T4.
- **목표:** architecture.md §3.2 · §3.4 · §5 · §6 · §10(worker 종료).
- **만들 것:** `internal/backend/*`, `internal/worker/*`, `cmd/worker/main.go`(설정 §8 · 시간 관계 검증 · `/metrics` · `/healthz` · SIGTERM 우아한 종료).
- **입출력:**
  - `backend.ParseList(json string, getenv func(string) string) ([]Backend, error)` — §8 의 필드 규칙(유일한 name, url/url_env 정확히 하나, tier ≥1, max_concurrency ≥1). `url_env` 의 값은 오류 메시지·로그에 넣지 않는다.
  - `backend.Client.Chat(ctx, Backend, body []byte) (status int, respBody []byte, err error)` — 요청 `model` 을 백엔드 `model` 로 바꿔 보낸다. `backend.Classify(status, err) Result`(OK · ClientError · Busy(429) · Error(5xx·연결) · Timeout).
  - `worker.New(Options{…, Registerer})`, `Run(ctx) error`: ctx 취소 = 우아한 종료(새 읽기 중지 → 진행 중 작업을 `ShutdownTimeout` 까지 기다림 → 남은 것은 손 뗌 → 빈 소비자 삭제). **`ShutdownTimeout=0` 이면 진행 중 작업을 즉시 포기**한다 — 테스트는 이것으로 "죽은 워커"를 흉내 낸다.
  - 응답 본문의 `model` 은 바꾸지 않는다(게이트웨이 몫).
- **검증 (`TEST_REDIS_ADDR` 필요, 백엔드는 `httptest` 가짜. 가짜는 호출 수를 세고, 채널로 응답 시점을 붙잡을 수 있다):**
  - `ParseList` 표: 정상, 중복 name, url·url_env 둘 다/둘 다 없음, tier 0, 잘못된 JSON, url_env 값이 오류 메시지에 안 나옴.
  - `Classify` 표: 200→OK, 400/404/422→ClientError, 429→Busy, 500/502/503→Error, 연결 거부→Error, ctx 마감→Timeout.
  - **계층 우선:** 낮은 부하(작업 10개를 하나씩 넣고 응답을 받은 뒤 다음) → 10개 모두 A(계층1). R1 리뷰 1번의 회귀 방지.
  - 정상 응답 → Reply(backend=A, attempts=1), 스트림 비어 있음, 슬롯 ZCARD 0.
  - 폴백: A 가 500 → B 에서 200, attempts=2, `fallbacks_total{from="A",to="B"}`=1.
  - 429 → 다른 백엔드로 재시도하되 A 의 회로 카운터는 그대로(Redis 키로 확인).
  - 클라이언트 오류: A 가 400 → 재시도 없이 400 본문 그대로, A 의 회로 카운터 리셋.
  - 모두 실패: A·B 500, MAX_ATTEMPTS=3 → 502 `upstream_unavailable`, 총 호출 ≤ 3.
  - **후보 없음:** 모든 백엔드 회로를 미리 열어 둠 → 즉시 502(마감보다 훨씬 빨리, 예: 마감 5s 에 대해 500ms 안), `outcome="no_backend"`.
  - 회로 차단: failures=2, A 가 계속 500 → 2번 뒤 이후 요청은 A 를 호출하지 않음(가짜 호출 수).
  - 마감 지난 작업 → 백엔드 호출 0, `outcome="expired"`.
  - **여유 없으면 읽지 않음:** 백엔드 하나(한도 1)에 붙잡힌 작업 1개 처리 중 → 두 번째 작업 Enqueue → `capacity_waits_total` 이 3 이상이 될 때까지 Eventually → 그 시점에 Lag==1, XPENDING 수==1.
  - **회수:** 워커 X(`ShutdownTimeout=0`)가 붙잡힌 작업을 처리 중일 때 X 의 ctx 취소 → 워커 Y(`CLAIM_MIN_IDLE` 300ms, `HEARTBEAT_INTERVAL` 100ms)가 Eventually 회수해 응답 Push, `reclaimed_total`=1. 전달 횟수가 MAX_DELIVERIES 를 넘은 작업 → 502, `outcome="poisoned"`.
  - **우아한 종료:** 붙잡힌 작업 처리 중 ctx 취소(`ShutdownTimeout` 5s) → 작업을 풀어 주면 응답이 Push 되고 Run 이 반환. 소비자가 `XINFO CONSUMERS` 에서 사라짐. 고루틴 누수 없음(테스트 전후 `runtime.NumGoroutine` 차이로 대략 확인).
  - `cmd/worker`: 시간 관계가 어긋난 설정(`CLAIM_MIN_IDLE` < 3×`HEARTBEAT_INTERVAL`)이면 시작 실패.
- **범위 밖:** 게이트웨이, k8s.

### T6 게이트웨이 (`internal/gateway`, `cmd/gateway`)

- **선행:** T3.
- **목표:** architecture.md §2 · §2.1 · §2.2 · §4 · §10(gateway 종료·프로브).
- **만들 것:** `internal/gateway/*`, `cmd/gateway/main.go`(설정 §8, 분배기 시작, 종료 순서 §10).
- **입출력:** `POST /v1/chat/completions`, `GET /v1/models`(`MODEL_NAME` 하나), `GET /healthz`, `GET /readyz`, `GET /metrics`. 응답 헤더 `X-Request-Id`(클라이언트 값 에코, 없으면 작업 id) · `X-LLMGW-Backend` · `X-LLMGW-Attempts`. 200 JSON 본문의 `model` 만 `MODEL_NAME` 으로 바꾼다.
- **검증 (`TEST_REDIS_ADDR` 필요. 워커 대신 테스트의 가짜 워커가 queue.Read 로 읽어 reply.Push 한다):**
  - §2.1 표의 행마다 하나씩: 200 · 400(JSON 오류, `stream:true`) · 404 · 413 · 429(Lag 를 MAX_QUEUE 까지 미리 채움, `Retry-After: 1`) · 백엔드 4xx 전달 · 502 · 504(`REQUEST_TIMEOUT` 200ms, 워커 없음) · 503(닫힌 Redis 클라이언트).
  - 큐 작업의 `reply_to`=POD_NAME, `deadline_ms` ≈ 지금 + REQUEST_TIMEOUT(±1s), `id` 는 서버가 만든 32자 hex.
  - **id 충돌 없음:** 두 요청이 같은 `X-Request-Id` 를 보내도 각자 자기 응답을 받음(가짜 워커가 본문에 작업 id 를 담아 돌려줌).
  - 클라이언트가 끊으면 대기자 등록이 풀리고, 뒤늦은 응답은 orphan 으로 세어짐.
  - **연결 수 고정:** 동시 200 요청 + 가짜 워커 → 전부 자기 응답. 게이트웨이 Redis 클라이언트에 `CLIENT SETNAME llmgw-gw-test` 를 걸고, 부하 중 `CLIENT LIST` 에서 그 이름의 연결 수 ≤ 풀 크기 + 1(분배기). ADR-014 의 증거.
  - `/readyz`: 분배기 시작 전 503, 시작 뒤 200, Redis 가 끊겨도 200(§10), 종료 시작 뒤 503. 종료 시작 후 `SHUTDOWN_DELAY` 동안 들어온 요청도 정상 처리.
- **범위 밖:** 실제 워커 연동(T7), 스트리밍.

### T7 프로세스 안 끝-끝 테스트 (`internal/e2e`)

- **선행:** T2 · T5 · T6.
- **목표:** gateway 1 + worker 2 + mockllm 3(httptest, 각자 실제 핸들러) + 진짜 Redis 를 한 테스트 프로세스에서 묶어 시나리오를 확인한다. 설정은 짧은 값(mock 지연 20ms, `BREAKER_OPEN` 300ms 등).
- **만들 것:** `internal/e2e/e2e_test.go`(`TEST_REDIS_ADDR` 없으면 Skip).
- **검증 시나리오 (`go test -race ./internal/e2e/...`):**
  1. 계층 우선: 요청 20개를 **하나씩** → 전부 200, `X-LLMGW-Backend` 전부 mock-a.
  2. 넘침: mock-a 한도(백엔드 `max_concurrency`)를 넘는 동시 요청 → 전부 200, 일부가 mock-b/c.
  3. 장애 주입: mock-a `fail_rate=1` → 이후 요청 전부 200(폴백). 회로가 열린 뒤(`breaker_opened_total` ≥1 을 Eventually 로 확인) mock-a 의 요청 수가 더 늘지 않음.
  4. 회복: fault 해제 → `BREAKER_OPEN` 지나면 Eventually 다시 mock-a 가 쓰임.
  5. 수용 제어: mock 을 느리게(지연을 채널로 붙잡음) + MAX_QUEUE 5 → 동시 30 요청 중 429 가 나오고, 나머지는 200 또는 504 뿐(그 밖의 코드 0개).
  6. 워커 죽음: mock 이 요청을 붙잡은 상태에서 그 작업을 쥔 워커(`ShutdownTimeout=0`)의 ctx 취소 → 붙잡음 해제 → 남은 워커가 회수해 클라이언트가 200 을 받음(마감 안).
- **범위 밖:** k8s.

### T8 컨테이너 · k8s 배포

- **선행:** T7, 그리고 메인이 사용자 확인 후 OrbStack k8s 를 켜 둔 상태.
- **목표:** architecture.md §10 · §11 대로 OrbStack k8s 에 올린다.
- **만들 것:** `Dockerfile`(멀티스테이지, `gcr.io/distroless/static:nonroot`, 세 바이너리), `.dockerignore`, `deploy/base/*`, `deploy/overlays/local/*`, `scripts/deploy-local.sh`(`docker build -t llm-gateway:dev` → `kubectl apply -k deploy/overlays/local` → `kubectl rollout restart` → `rollout status`). §8 시간 관계(grace 워커 45 · 게이트웨이 75)를 매니페스트에 반영. 모든 Deployment 에 `POD_NAME` 을 downward API(`metadata.name`)로 넣는다. architecture.md 의 `TODO(verify)` 두 곳을 확인 결과로 바꾼다.
- **검증:**
  - `kubectl kustomize deploy/overlays/local` 오류 없음, `kubectl apply --dry-run=server -k deploy/overlays/local` 통과.
  - `kubectl --context orbstack -n llm-gateway get pods` 8개 모두 Running/Ready, 재시작 0.
  - `curl -s -i localhost:18000/v1/chat/completions -d '…'` → 200, `X-LLMGW-Backend` 있음. `curl localhost:18000/readyz` → 200.
  - `kubectl exec deploy/redis -- redis-cli CONFIG GET maxmemory` → 134217728.
  - 기록: 이미지 크기(목표 50MB 이하), 파드별 메모리(`kubectl top` 이 없으면 OrbStack 표시로 대체).
- **범위 밖:** KEDA, Prometheus, CI.

### V1 클러스터 시나리오 검증 (1단계 마감)

- **선행:** T8.
- **목표:** T7 의 시나리오 1 · 3 · 4 · 6 을 실제 클러스터에서 재현하고 숫자를 남긴다. 파일은 바꾸지 않는다.
- **방법:** 장애 주입은 `kubectl -n llm-gateway port-forward svc/mock-a 18101:8000` 후 `curl -X PUT localhost:18101/admin/fault …`(distroless 라 exec 불가). 워커 죽이기는 `kubectl delete pod --grace-period=0 --force`. 요청은 셸 반복(`curl` 50회). k6 는 2단계.
- **보고:** 시나리오별 명령 · 상태 코드 분포 · `X-LLMGW-Backend` 분포 · 각 워커 `/metrics`(port-forward)의 fallbacks · breaker_opened · reclaimed 값. 메인이 `progress.md` 에 옮겨 적는다.

## 1.5단계 — 진짜 vLLM 연결 (ADR-018)

### 준비 (끝남, 2026-12-17)
- `.env` 에 `VLLM_URL`(`http://<호스트>:<포트>`, `/v1` 없이 — 게이트웨이가 `/v1/chat/completions` 를 붙인다). 값은 출력하지 않는다.
- 연결 확인은 메인이 했다(ADR-018): `/v1/models` 200, 짧은 채팅 1건 200 · 0.37s, 인증 없음, 컨텍스트 4096.
- **진짜 vLLM 에는 부하를 주지 않는다**(ADR-018 제약). 동시 요청 측정 · k6 는 모의 백엔드로만. 그래서 원래 계획한 S1(동시 1 · 4 · 8 · 16 측정)은 하지 않는다.

### 결정 (끝남)
- ADR-019: 진짜 vLLM 은 별도 오버레이 `deploy/overlays/vllm` 에만. `overlays/local` 은 모의 서버만(부하용).
- ADR-020: `BACKENDS` 에 `model_env`. 서빙 이름은 `.env` 의 `VLLM_MODEL` 로만.

### T9 진짜 vLLM 연결 (`model_env` · `overlays/vllm`)
- **목표:** 모의 서버와 같은 인터페이스로 진짜 vLLM 을 계층 1 에 붙이되, 주소와 서빙 이름은 저장소에 남기지 않는다.
- **만들 것 / 고칠 것:**
  - `internal/backend/backend.go` · `backend_test.go`: `model_env` 추가. `model` 과 `model_env` 는 정확히 하나. 값이 비면 키 이름만 담은 오류(값은 넣지 않음). 표 주도 테스트로 둘 다 · 둘 다 없음 · 빈 값 · 정상.
  - `deploy/overlays/vllm/{kustomization.yaml,backends.json}`: `../../base` 위에 `vllm`(계층 1, `max_concurrency` 2, `url_env: VLLM_URL`, `model_env: VLLM_MODEL`) + mock-a · mock-b · mock-c(계층 2). 워커에 Secret `llm-gateway-vllm` 의 `VLLM_URL` · `VLLM_MODEL` 을 `secretKeyRef` 로 넣는 패치.
  - `scripts/deploy-local.sh`: 인자로 오버레이 이름(`local` 기본, `vllm`). `vllm` 이면 `.env` 에서 두 값을 읽어 `kubectl create secret generic … --dry-run=client -o yaml | kubectl apply -f -` 로 Secret 을 만든다(값을 출력하지 않음, Secret 매니페스트 파일을 만들지 않음).
  - `.env.example`: `VLLM_MODEL` 키(메인이 이미 추가). `architecture.md` §8 `BACKENDS` 규칙 · §10 오버레이 두 개.
- **건드리지 말 것:** `deploy/overlays/local`(모의 서버만 그대로), 다른 Go 패키지.
- **검증 조건:**
  1. `go test -race ./internal/backend/...` · `go vet ./...` · `gofmt -l .` 깨끗.
  2. `kubectl kustomize deploy/overlays/local` 출력에 `vllm` · `VLLM_` 가 **없다**(부하 구성에 진짜 vLLM 이 구조적으로 없음).
  3. `kubectl kustomize deploy/overlays/vllm` 출력에 주소 · 서빙 이름 값이 **없다**(`.env` 값으로 grep, 값은 출력하지 않음).
  4. OrbStack k8s 에 `vllm` 오버레이 배포 → 파드 Ready → 게이트웨이로 짧은 요청 1건이 200 이고 `X-LLMGW-Backend: vllm`(k8s 파드에서 모델 서버 PC 로 닿는지 확인).
  5. `git status` 에 Secret 파일 · `.env` 가 없다.
- **진짜 vLLM 요청 상한(ADR-018):** 이 태스크 전체에서 vLLM 으로 가는 요청 10건 이하, 동시 2 이하, `max_tokens` 32 이하.
- **범위 밖:** 폴백 시연(→ V2), 부하 측정(2단계, 모의만), 인증 헤더(지금 vLLM 은 인증 없음).

### V2 진짜 vLLM 폴백 시연 (T9 뒤)
- vLLM 계층 1 에서 응답 → 동시 3건이면 2건 vLLM · 1건 모의(계층 2 로 넘침) → Secret 의 `VLLM_URL` 을 닫힌 포트로 바꿔 워커 재시작 → 회로가 열리고 모의로 폴백(5xx 0) → 원래 값으로 복구 → 다시 vLLM. 진짜 vLLM 요청은 합계 10건 이하. 끝나면 네임스페이스를 지우고 k8s 를 끈다.

## 2단계 태스크 (설계: architecture §15, ADR-021 ~ 027)

### 순서와 병렬

```
R2 설계 리뷰 → 명세 확정
  → {T10 관측 스택 + 게이트웨이 풀 지표, T11 남은 소비자 정리}   (병렬: 파일 안 겹침)
  → T12 KEDA · metrics-server 설치 + load 오버레이 + 런 격리 스크립트
  → T13 k6 Job · 시나리오 L1~L4 · 실행 스크립트
  → V3 L1 · L2 를 구성별로 (기준선 · 비교)
  → V4 L3 · L4 · L5 를 KEDA 에서 (천장 · 장애 · 오래 버티기)
  → 결과 정리(§13 숫자 보강, progress, 세션 기록)
```

- 부하 대상은 모의 백엔드만(ADR-018). 클러스터 · 관측 스택은 V 가 끝나면 내린다(상시 규칙 9).
- R2 리뷰 반영 완료(ADR-028, architecture §15 개정, `docs/sessions/R2.md`). 태스크별 상세 명세(대상 파일 · 검증 조건)는 다음에 여기에 쓴다.

### R2 2단계 설계 리뷰 (읽기 전용) — 끝남
- **대상:** architecture §15 · §9 · §11 · §13 · §14, ADR-021 ~ 027, 그리고 지금 코드(`internal/worker` · `internal/queue` · `internal/gateway` · `deploy/**`).
- **볼 것:** 판정 기준의 숫자가 보정 지연 · 용량 계산과 맞는가, KEDA lagCount 와 "여유 있을 때만 읽기"(§3.2)가 맞물리는가(lag 가 확장을 부르는데 읽기 경쟁 · pending 대기가 숫자를 흐리지 않는가), 축소 때 우아한 종료 · 회수와의 상호작용, CPU HPA 비교가 공정한가, 같은 기계에서의 부하 발생기 간섭, 메모리 예산, 빠진 지표, 소비자 정리의 경쟁 조건.
- **보고:** 지적마다 심각도 · 근거(파일 · 절) · 제안. 고치지 않는다.

## 3단계 (윤곽)

- **2단계:** 아래 「2단계 태스크」로 옮김.
- **3단계:** GitHub Actions(테스트 + Redis 서비스 컨테이너, 이미지 빌드) → Argo CD(`deploy/` 를 바라봄) → 소개 README(구성도 · 숫자 · 설계 판단).
