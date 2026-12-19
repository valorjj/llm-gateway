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
| 여유 | ~01-13 | vLLM 쪽 보강(ADR-035): 스트리밍(SSE) 지원과 TTFT 측정(ADR-036 ~ 052), 그 뒤 회고 | ③ vLLM 서빙(스트리밍 · 취소 · TTFT) ⑤ 테스트와 검증 설계 |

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
R2 설계 리뷰(끝남, ADR-028)
  → {T10 관측 스택 매니페스트 · 대시보드, T11 Go 지표 · 남은 소비자 정리}   (병렬: T10 은 deploy/monitoring · scripts, T11 은 Go 만)
  → T12 KEDA · metrics-server 설치 + load 오버레이 4구성
  → T13 k6 Job · 시나리오 L1~L5 · 런 스크립트
  → V3 L1 · L2 를 구성별로 (기준선 · 비교)
  → V4 L3 · L4 · L5 를 KEDA 에서 (천장 · 장애 · 오래 버티기)
  → 결과 정리(§13 숫자 보강, progress, 세션 기록)
```

- 부하 대상은 모의 백엔드만(ADR-018). 클러스터 · 관측 스택은 V 가 끝나면 내린다(상시 규칙 9).
- R2 리뷰 반영 완료(ADR-028, architecture §15 개정, `docs/sessions/R2.md`).
- **버전 고정 규칙(T10 · T12 · T13):** 이미지 · 릴리스 YAML 은 태그(가능하면 다이제스트까지)를 고정한다. 고른 버전과 그 버전이 k8s v1.36 을 지원한다는 근거(릴리스 노트 · 호환 표 링크)를 보고에 적고, 메인이 ADR-022 의 `TODO(verify)` 를 닫는다. `latest` 금지.
- **설치물 내려받기:** 공식 릴리스 URL 에서 `curl` 로 받아 `deploy/addons/<이름>/<버전>.yaml` 로 저장소에 넣는다(재현 · 리뷰 가능). 실행 중 원격 URL 을 바로 `apply` 하지 않는다.

### R2 2단계 설계 리뷰 (읽기 전용) — 끝남
- **대상:** architecture §15 · §9 · §11 · §13 · §14, ADR-021 ~ 027, 그리고 지금 코드(`internal/worker` · `internal/queue` · `internal/gateway` · `deploy/**`).
- **볼 것:** 판정 기준의 숫자가 보정 지연 · 용량 계산과 맞는가, KEDA lagCount 와 "여유 있을 때만 읽기"(§3.2)가 맞물리는가(lag 가 확장을 부르는데 읽기 경쟁 · pending 대기가 숫자를 흐리지 않는가), 축소 때 우아한 종료 · 회수와의 상호작용, CPU HPA 비교가 공정한가, 같은 기계에서의 부하 발생기 간섭, 메모리 예산, 빠진 지표, 소비자 정리의 경쟁 조건.
- **보고:** 지적마다 심각도 · 근거(파일 · 절) · 제안. 고치지 않는다.

### T10 관측 스택 매니페스트 · 대시보드 (`deploy/monitoring`)

- **선행:** 없음(T11 과 병렬). 새 지표 이름은 architecture §9 · §15.2 를 기준으로 쓰고, 값이 들어오는 확인은 T11 이 합쳐진 뒤 T12 에서 한다.
- **목표:** §15.2 의 Prometheus 1 · Grafana 1 을 별도 네임스페이스에 직접 매니페스트로 올리고, 판정 기준을 볼 대시보드 한 장을 프로비저닝한다(ADR-021).
- **만들 것:**
  - `deploy/monitoring/kustomization.yaml`(namespace `llm-gateway-mon`), `namespace.yaml`, `prometheus.yaml`(ServiceAccount · ClusterRole(pods · nodes · nodes/proxy · nodes/metrics 읽기) · ClusterRoleBinding · ConfigMap(설정) · Deployment · Service ClusterIP), `grafana.yaml`(Deployment · Service ClusterIP · 프로비저닝 ConfigMap: 데이터소스, 대시보드 공급자), `dashboards/llm-gateway.json`(configMapGenerator 로 넣음).
  - `scripts/monitoring.sh up|down|forward`: `up` = Grafana 관리자 비밀번호를 무작위로 만들어 Secret `grafana-admin` 을 `--dry-run=client -o yaml | kubectl apply -f -` 로 넣고(이미 있으면 그대로, 값 출력 안 함) `kubectl apply -k deploy/monitoring` → `rollout status`. `down` = 네임스페이스 삭제. `forward` = `svc/prometheus` 19090:9090, `svc/grafana` 13000:3000 port-forward(백그라운드, 끝낼 때 같이 정리).
  - architecture §11 포트 표 · §15.2 를 실제와 맞게 고친다(바뀐 게 있으면).
- **입출력 · 설정:**
  - Prometheus: 스크랩 5s · 평가 5s, `--storage.tsdb.retention.time=2d`, `--web.enable-remote-write-receiver`, `emptyDir`, 요청 100m/256Mi · 한도 1 CPU/512Mi. 스크랩 잡 셋 — ① `kubernetes_sd_configs` pods, 네임스페이스 `llm-gateway`, 라벨 `app` 이 gateway|worker|mock-a|mock-b|mock-c 인 파드의 `/metrics`(포트는 컨테이너 포트 이름으로), 라벨 `app` · `pod` 를 남김 ② kubelet cAdvisor(노드 → `/api/v1/nodes/<node>/proxy/metrics/cadvisor`), ③ KEDA 오퍼레이터 지표(네임스페이스 `keda`, 아직 없으면 대상 0 이어도 오류 아님). 노드 이름 · IP 라벨은 relabel 로 지운다(공개 저장소 · 캡처 규칙).
  - Grafana: 익명 Viewer, 로그인 폼 끔, 관리자 비밀번호는 Secret 에서, 요청 50m/128Mi · 한도 500m/256Mi. 데이터소스 uid `prom` 고정.
  - 대시보드: §15.2 의 6줄(① k6 도착률 · 코드별 · dropped ② 게이트웨이 p50/p95/p99 ③ lag · pending · 워커 수 ④ 워커 CPU · 노드 CPU ⑤ 백엔드별 처리량 · 폴백 · 회로 ⑥ 게이트웨이 CPU · inflight · Redis 풀). 변수 `testid`(k6 run_id). k6 지표 이름은 k6 Prometheus remote write 출력의 이름(`k6_http_reqs_total` 등)을 공식 문서로 확인해 쓴다. 큐 게이지는 게이트웨이 2개가 같은 값을 내므로 `max()`.
- **건드리지 말 것:** Go 코드, `deploy/base` · `deploy/overlays/*`, `scripts/deploy-local.sh`.
- **검증 조건:**
  1. `kubectl kustomize deploy/monitoring` 오류 없음. 출력에 `type: LoadBalancer` · `NodePort` 없음, 평문 비밀번호 없음(`grep -i password` 가 Secret 참조 줄뿐).
  2. `bash -n scripts/monitoring.sh`. OrbStack k8s 에서 `scripts/deploy-local.sh local` 뒤 `scripts/monitoring.sh up` → 두 파드 Ready.
  3. `scripts/monitoring.sh forward` 후 `curl -s localhost:19090/api/v1/targets` 에서 llm-gateway 파드 7개(gateway 2 · worker 2 · mock 3, redis 제외) 와 cAdvisor 가 `health="up"`.
  4. `curl -s 'localhost:19090/api/v1/query?query=llmgw_gateway_requests_total'` 결과가 비어 있지 않음(요청 몇 건 뒤), `container_cpu_usage_seconds_total{namespace="llm-gateway"}` 도 있음.
  5. remote write 수신 확인: `curl -s -o /dev/null -w '%{http_code}' -X POST localhost:19090/api/v1/write` 가 404 가 아님(400 · 204 등).
  6. `curl -s localhost:13000/api/dashboards/uid/<uid>` 200(익명), 데이터소스 `prom` 이 `/api/datasources/uid/prom/health` OK.
  7. 메모리: 두 파드 합계 `kubectl top`(없으면 OrbStack 표시) 값을 보고에 적는다. 끝나면 `scripts/monitoring.sh down`.
- **범위 밖:** 새 Go 지표(T11), KEDA · metrics-server(T12), k6(T13), 알림 · Alertmanager.

### T11 Go 지표 보강 · 남은 소비자 정리 (`internal/{queue,gateway,worker}`, `cmd/{gateway,worker}`)

- **선행:** 없음(T10 과 병렬).
- **목표:** §15.2 의 새 지표와 §15.6(ADR-026)의 소비자 정리를 넣는다. 동작은 바꾸지 않는다(지표 · 정리만).
- **만들 것 / 고칠 것:**
  - `internal/queue`: `GroupStats(ctx) (lag, pending int64, err error)` — `XINFO GROUPS` 의 `workers` 그룹 lag(nil 이면 기존 `Lag` 의 대체 규칙) · pending. `IdleConsumers(ctx, minIdle) ([]string, error)` — `XINFO CONSUMERS` 에서 pending 0 이고 기준 시간 이상 조용한 이름들. 기준은 Redis 7 의 `inactive`(마지막 성공 읽기, 없으면 `idle`)를 쓰고, 고른 이유와 실제 값 관찰을 보고에 적는다(`TODO(verify)` 닫기). 기존 `DeleteConsumer`(Lua, pending 0 일 때만)를 그대로 쓴다.
  - `internal/gateway` · `cmd/gateway`: ① 지연 히스토그램 버킷에 3 · 4 · 6 · 8 을 더한다(나머지 유지). ② 스크랩 때 `GroupStats` 를 1s 타임아웃으로 불러 `llmgw_queue_lag` · `llmgw_queue_pending` 게이지를 내는 `prometheus.Collector`(실패하면 그 스크랩에선 값을 내지 않고 `llmgw_queue_stats_errors_total` +1). ③ go-redis `PoolStats()` 를 내는 Collector: `llmgw_gateway_redis_pool_{hits,misses,timeouts}_total`(counter) · `llmgw_gateway_redis_pool_{total,idle}_conns`(gauge).
  - `internal/worker` · `cmd/worker`: ① `llmgw_worker_inflight`(처리 중 작업 수, `process` 진입/종료로 증감). ② `llmgw_worker_breaker_open{backend}` — 스크랩 때 `breaker.Open` 을 1s 타임아웃으로 불러 0/1(실패 시 값 생략). ③ 회수 루프가 `CONSUMER_GC_INTERVAL`(기본 1m)마다 `IdleConsumers(CONSUMER_GC_IDLE)`(기본 10m) → 자기 자신은 빼고 `DeleteConsumer` → `llmgw_worker_consumers_deleted_total` 에 더하고 로그(`consumer` 이름, 수). 시간 관계 검증에 `CONSUMER_GC_IDLE ≥ 10 × CLAIM_MIN_IDLE` 을 더한다(살아 있는 소비자는 짧은 주기로 읽으므로).
  - architecture §8(새 설정) · §9(이름이 바뀌었으면) · §15.6 을 구현과 맞춘다.
- **건드리지 말 것:** `deploy/**`, `scripts/**`, `internal/{slots,breaker,reply,backend,mockllm}` 의 동작.
- **검증 조건 (`TEST_REDIS_ADDR` 필요):**
  1. `go test -race ./internal/queue/... ./internal/gateway/... ./internal/worker/... ./cmd/...` · `go vet ./...` · `gofmt -l .` 깨끗.
  2. `GroupStats`: Enqueue 3 → Read 1 → (lag 2, pending 1). Done → (2, 0).
  3. `IdleConsumers`: 소비자 A(pending 1, 오래 조용) · B(pending 0, 오래 조용) · C(pending 0, 방금 읽음) → B 만. 짧은 기준(수백 ms) + `Eventually`.
  4. **BLOCK 중 삭제(R2 10번):** 소비자 X 가 `XREADGROUP BLOCK` 으로 기다리는 동안 X 를 `DeleteConsumer` → 그 뒤 Enqueue 한 작업을 X 가 정상으로 받거나(소비자 재생성) 다른 소비자가 받는다 — 작업이 사라지거나 두 번 처리되지 않음을 확인하고 실제 동작을 보고에 적는다.
  5. 워커 정리: 가짜로 만든 빈 소비자 2개(오래 조용) + 살아 있는 워커 1개 → 짧은 `CONSUMER_GC_*` 로 Eventually 2개만 삭제, 워커 자신은 남음, 카운터 2.
  6. 게이트웨이 `/metrics` 에 `llmgw_queue_lag` · `llmgw_queue_pending` · `llmgw_gateway_redis_pool_*` 가 있고, 히스토그램에 `le="4"` · `le="6"`. Redis 를 닫으면 큐 게이지는 빠지고 오류 카운터가 오르며 스크랩은 1s 안에 끝남.
  7. 워커 `/metrics` 에 `llmgw_worker_inflight`(붙잡은 작업 1개 동안 1) · `llmgw_worker_breaker_open{backend="…"}`(회로를 열면 1).
  8. 기존 테스트(`internal/e2e` 포함) 회귀 없음: `go test -race ./internal/e2e/...`.
- **범위 밖:** 대시보드 · 매니페스트(T10), 확장 장치(T12), 수용 제어 원자화(§14 그대로).

### T12 확장 장치 · 부하 구성 (`deploy/addons`, `deploy/components`, `deploy/overlays/load*`)

- **선행:** T10 · T11 커밋.
- **목표:** §15.1 · §15.3 · §15.4 의 부하 구성 네 가지를 만들고, KEDA 와 CPU HPA 가 실제로 워커 수를 바꾸는지 확인한다.
- **만들 것:**
  - `deploy/addons/keda/<버전>.yaml`, `deploy/addons/metrics-server/<버전>.yaml`(공식 릴리스 그대로 저장, 버전 고정 규칙). `scripts/addons.sh up|down`(apply · CRD Ready 대기 / 삭제). metrics-server 가 OrbStack kubelet 인증서 때문에 안 뜨면 `--kubelet-insecure-tls` 를 kustomize 패치로만 더하고(원본 파일은 그대로) 이유를 보고에 적는다.
  - `deploy/overlays/load/`: `../../base` 위에 — §15.3 의 모의 지연 표(mock-a 계층 1, mock-b · mock-c 계층 2, `MOCK_PER_TOKEN_MS` 10), `MAX_QUEUE=50`, 워커 `replicas: 2`, `worker-backends` 는 모의 셋만. `overlays/local` 은 건드리지 않는다.
  - `deploy/overlays/load-fixed12/`: `../load` + 워커 `replicas: 12`.
  - `deploy/components/scale-keda/`: `ScaledObject`(§15.4: 트리거 ~~`lagCount` 4 · `pendingEntriesCount` 4~~ → `streamLength` 4(ADR-029), 주소 `redis.llm-gateway.svc.cluster.local:6379`, 스트림 `llmgw:jobs`, 그룹 `workers`, min 1 · max 12, polling 5s, `advanced.horizontalPodAutoscalerConfig.behavior` = 확장 0s · 15s 마다 4 Pods / 축소 60s · 30s 마다 50%) + 워커 `replicas` 를 지우는 패치.
  - `deploy/components/scale-cpu-hpa/`: `autoscaling/v2` HPA(CPU 평균 사용률 70%, min 1 · max 12, 같은 `behavior`) + 같은 `replicas` 제거 패치.
  - `deploy/overlays/load-hpa/` · `deploy/overlays/load-keda/`: `../load` + 해당 component.
  - `scripts/deploy-local.sh` 가 `load*` 오버레이 이름을 받게 한다(지금 구조 유지, Redis 재시작 안 함 규칙 유지).
  - architecture §10 · §15.1 · §15.4 를 실제와 맞춘다.
- **건드리지 말 것:** Go 코드, `deploy/overlays/{local,vllm}`, `deploy/monitoring`.
- **검증 조건:**
  1. 네 오버레이 `kubectl kustomize` 오류 없음. `load-keda` · `load-hpa` 출력의 워커 Deployment 에 `replicas` 없음. 네 출력 모두 `vllm` · `VLLM_` 없음. `local` 출력이 이 태스크 전과 같음(`diff`, **bash 로**).
  2. `scripts/addons.sh up` → `kubectl get crd scaledobjects.keda.sh`, `kubectl top nodes` 가 값을 냄.
  3. `load-keda` 배포: 유휴일 때 워커 1. 메인 검증용 짧은 부하 — `kubectl run` 일회성 파드(curl 이미지 고정 태그)로 게이트웨이에 동시 40 요청을 60초 동안 — 중 워커 수가 4 이상으로 늘고(`kubectl get hpa` · 파드 수), 부하가 끝나고 3분 안에 다시 줄어듦. KEDA 가 만든 HPA 의 `behavior` 가 설정값과 같음.
  4. `load-hpa` 배포: `kubectl get hpa` 의 CPU 값이 `<unknown>` 이 아님. 같은 짧은 부하 중 워커 수 변화를 기록(늘지 않아도 실패 아님 — §13 의 가설, 숫자만 적음).
  5. `load` · `load-fixed12`: 워커 2 · 12 가 Ready. 모의 서버 env 가 §15.3 표와 같음(`kubectl get deploy -o jsonpath`).
  6. 끝나면 네임스페이스 삭제, `scripts/addons.sh down` 여부는 보고에 적고 메인이 정한다.
- **범위 밖:** k6 · 시나리오(T13), 정식 측정(V3 · V4).

- **추가 명세 (T12 재검증 뒤, ADR-029):** 재배포 직후 KEDA 가 확장하지 않는 런이 나왔고, 원인은 부하 중 Redis `lag` 가 nil 이 되는 것(KEDA 는 0 으로 읽음)과 ADR-028 식의 빈틈이었다.
  - `deploy/components/scale-keda/scaledobject.yaml`: 트리거를 `streamLength: "4"` 하나로 바꾼다.
  - `internal/queue`: `GroupStats` 의 lag 를 `max(0, XLEN − pending)` 로 계산한다(Redis `lag` 필드는 쓰지 않음, 그룹 · 스트림이 없을 때 규칙은 그대로). `Lag` 도 같은 값. 테스트: 동시 처리 순서를 섞어 `XDEL` 한 뒤에도(Redis lag 가 nil 이 되는 상황) 대기 수가 정확한지, pending 이 XLEN 보다 클 때 0.
  - 검증: `go test -race ./internal/queue/... ./internal/gateway/... ./internal/e2e/...`, 그리고 **재배포 직후(5s · 15s · 40s 대기) 부하 세 번** 모두 워커가 대기 수만큼 늘어남(HPA 의 지표 값과 Redis `XLEN` 이 맞음). CPU HPA 비교는 다시 돌릴 필요 없음.

### T13 k6 Job · 시나리오 · 런 스크립트 (`deploy/loadtest`, `scripts/loadtest.sh`)

- **선행:** T12.
- **목표:** §15.5 의 시나리오 L1~L5 를 같은 스크립트로 돌리고, 런 하나를 명령 하나로 재현한다(ADR-023 · 024).
- **만들 것:**
  - `deploy/loadtest/k6/scenarios.js`: 환경변수 `SCENARIO`(L1~L5) 하나로 단계를 고른다. 모두 `ramping-arrival-rate`/`constant-arrival-rate`(열린 모델), `preAllocatedVUs` · `maxVUs` 는 "도착률 × 최대 응답 시간(8s) × 1.5" 이상. 요청은 `max_tokens` 64 · 128 · 256 을 고르게, 프롬프트는 `max_tokens` 이상 단어(§15.3). 단계마다 태그 `stage`. L4 는 2분째 · 4분째에 `http://mock-a:8000/admin/fault` 로 `fail_rate` 1 · 0(별도 시나리오 exec, 응답 코드 확인). `thresholds` 는 두지 않는다(판정은 §15.5 PromQL) — 대신 `handleSummary` 로 코드별 수 · p50/p95/p99 · `dropped_iterations` 를 JSON 으로 stdout 끝에 찍는다.
  - 요청의 `model` 은 게이트웨이 `MODEL_NAME`(기본 `llmgw-default`). 다른 이름은 404 다(T10 에서 확인).
  - `deploy/loadtest/job.yaml`: `grafana/k6:<고정 태그>` Job, `backoffLimit: 0`, `ttlSecondsAfterFinished` 600, CPU 한도 1 · 메모리 512Mi, 스크립트 ConfigMap(configMapGenerator), 출력 `experimental-prometheus-rw` → `http://prometheus.llm-gateway-mon.svc:9090/api/v1/write`, `K6_PROMETHEUS_RW_TREND_STATS=p(50),p(95),p(99)`, 태그 `testid`. 대상은 `http://gateway.llm-gateway.svc:18000`(Service `gateway` 의 포트는 18000, T12 에서 확인).
  - `scripts/loadtest.sh <구성> <시나리오>`: ① `run_id=<날짜시각>-<구성>-<시나리오>` ② 네임스페이스 `llm-gateway` 삭제 → 대기 → `deploy-local.sh <구성>` → 모든 파드 Ready → 소비자 그룹 `workers` 가 생겼는지(`XINFO GROUPS`) → `load-keda` 면 HPA `keda-hpa-worker` 의 지표가 `<unknown>` 이 아니고 `load-hpa` 면 CPU 지표가 나오는지 → 30s 안정 대기 ③ k6 Job 생성(run_id · SCENARIO 주입) → 완료 대기 ④ Job 로그를 `loadtest/results/<run_id>/k6.log` · 끝 요약을 `summary.json` ⑤ 시작 · 끝 시각(UTC)과 구성 · 이미지 태그를 `meta.json` ⑥ Prometheus 에서 §15.5 판정 쿼리(구간 = 시작~끝)를 돌려 `verdict.json`. 판정 쿼리는 `scripts/verdict.promql`(또는 스크립트 안)에 기준 번호별로 적는다. 관측 스택 · 애드온이 없으면 안내하고 멈춘다.
  - `docs/architecture.md` §15.5 에 실행 방법 한 줄, `README` 는 건드리지 않음.
- **건드리지 말 것:** Go 코드, `deploy/{base,overlays,components,monitoring,addons}` (필요하면 보고).
- **검증 조건:**
  1. `bash -n scripts/loadtest.sh`, `kubectl kustomize deploy/loadtest` 오류 없음. k6 스크립트 문법: `docker run --rm -v …:/s grafana/k6:<태그> inspect /s/scenarios.js`(SCENARIO 마다).
  2. **연습 런:** 스크립트에 `SCENARIO=SMOKE`(2 rps 1분)를 더해 `scripts/loadtest.sh load SMOKE` → Job 성공, `summary.json` 에 200 약 120건 · `dropped_iterations` 0 · 5xx 0, `verdict.json` 이 생김.
  3. Prometheus 에 `k6_http_reqs_total{testid="<run_id>"}`(이름은 T10 에서 확인한 것) 가 있고, 게이트웨이 `llmgw_gateway_requests_total` 증가분과 k6 건수 차이가 2% 이내.
  4. 런을 두 번 연달아 돌려도 둘째 런 시작 때 큐 lag 0 · HPA/ScaledObject 잔재 없음(런 격리).
  5. `git status` 에 `loadtest/results/` 가 나오지 않음(.gitignore).
- **범위 밖:** L1~L5 정식 실행과 해석(V3 · V4).

### V3 L1 · L2 구성별 측정 (기준선 · 비교) — 끝 (결과: architecture §13)
- **선행:** T13. 관측 스택 · 애드온 켬.
- **실행:** `scripts/loadtest.sh` 로 L1 × {load, load-hpa, load-keda}, L2 × {load, load-hpa, load-keda, load-fixed12}. 런 사이 2분 쉼. 무효 조건(§15.5 기준 0)에 걸리면 한 번만 다시.
- **보고:** 런마다 run_id · `summary.json` 요점 · `verdict.json` 의 기준 1 · 3 · 4 · 6 통과/실패와 숫자, 워커 수 시간표(Prometheus 쿼리 결과), pod-seconds. 대시보드 캡처(노드 이름 · IP 없게) 경로. 파일은 바꾸지 않는다(결과는 git 제외 폴더).

### V4 L3 · L4 · L5 (KEDA) — 하지 않음 (ADR-030)
- **선행:** V3.
- **실행:** `load-keda` 에서 L3 · L4 · L5. 
- **보고:** 기준 2 · 5 · 6 과 L4 의 폴백 · 회로 열림/닫힘 시각, 5xx 수. V3 와 같은 형식. 끝나면 네임스페이스 · 관측 · 애드온을 내리고 k8s 를 끌지 메인에 묻는다.

## 3단계 (윤곽)

- **2단계:** 아래 「2단계 태스크」로 옮김.
- **3단계:** 아래 「3단계 태스크」.

## 3단계 태스크 (설계: architecture §16, ADR-031 ~ 033)

순서: T14 → (메인: 푸시 승인. GHCR 공개 전환은 필요 없었다) → T15 → D1. T15 의 설치 · 스크립트 부분은 T14 와 파일이 겹치지 않아 먼저 해도 되지만, 끝-끝 확인은 T14 가 푸시된 뒤다.

### T14 GitHub Actions CI · 다중 아키텍처 이미지 · 태그 커밋
- **목표:** §16.1 그대로. `main` 푸시 한 번으로 테스트 → GHCR 이미지 → gitops 오버레이 태그 커밋이 이어진다.
- **만들 것:** `.github/workflows/ci.yml`, `deploy/overlays/gitops/kustomization.yaml`(`../local` + `images: [{name: llm-gateway, newName: ghcr.io/<저장소 소문자>, newTag: <지금 HEAD SHA>}]`).
- **고칠 것:** `Dockerfile`(빌드 단계 `FROM --platform=$BUILDPLATFORM`, `ARG TARGETOS TARGETARCH`, `GOOS`/`GOARCH` 지정. 로컬 `docker build` 결과는 그대로여야 한다), architecture §16.1(다른 점이 생기면).
- **건드리지 말 것:** `deploy/base` · 다른 오버레이 · `scripts/deploy-local.sh` · Go 코드.
- **규칙:** 외부 액션은 커밋 SHA 고정 + `# vX.Y.Z` 주석(고른 버전과 근거를 보고에). 태그 바꾸기는 러너에 있는 도구로(`yq` 등, 있다는 근거를 보고에 — 없으면 `sed` 로, 이유를 주석). 비밀값 · 개인 정보 없음.
- **검증:**
  1. `docker build -t llm-gateway:dev .` 성공, `scripts/deploy-local.sh local` 뒤 `curl localhost:18000/readyz` → 200.
  2. `docker buildx build --platform linux/amd64,linux/arm64 .` 성공(푸시 없이).
  3. `kubectl kustomize deploy/overlays/gitops` 의 우리 이미지가 모두 `ghcr.io/…:<SHA>`, redis 는 그대로.
  4. 워크플로 YAML 이 파싱되고(`python3` 에 yaml 이 없으면 `ruby -ryaml`), 잡 의존 · 권한 · 경로 필터가 §16.1 과 같다는 것을 보고에 표로.
  5. 실제 GitHub 실행은 메인이 푸시 승인을 받은 뒤 확인한다(서브는 푸시하지 않음).
- **범위 밖:** Argo CD, README.

### T15 Argo CD 설치 · Application · 스크립트 — 끝 (기록: `docs/sessions/T15.md`)
- **목표:** §16.2 그대로. `scripts/argocd.sh up` 한 줄로 Argo CD 가 GitHub `main` 의 gitops 오버레이를 동기화해 GHCR 이미지로 앱이 뜬다.
- **만들 것:** `deploy/addons/argocd/<버전>.yaml`(공식 `install.yaml` 그대로, 버전 고정 규칙), 필요하면 같은 폴더의 `kustomization.yaml`(dex · notifications `replicas: 0` 패치, 원본은 그대로), `deploy/argocd/application.yaml`, `scripts/argocd.sh up|down|ui`.
- **고칠 것:** architecture §16.2(다른 점), §11(18443 이 실제와 다르면).
- **건드리지 말 것:** `deploy/base` · 다른 오버레이 · `.github/**` · `deploy/overlays/gitops/**`(T14 소유).
- **검증:** (T14 가 푸시되고 CI 가 초록인 뒤)
  1. `scripts/argocd.sh up` → Application `Synced` · `Healthy`.
  2. 우리 Deployment 다섯 개의 이미지가 gitops 오버레이의 `ghcr.io/…:<SHA>` 와 같다.
  3. `curl localhost:18000/v1/chat/completions`(모델 `llmgw-default`) → 200.
  4. 게이트웨이 Deployment 의 `replicas` 를 손으로 바꾸면 `selfHeal` 로 되돌아온다.
  5. `scripts/argocd.sh down` 뒤 `argocd` 네임스페이스가 없다. 켜져 있을 때 Argo CD 파드 메모리 합계(`kubectl top pods -n argocd`)를 보고에.
- **범위 밖:** Image Updater, 알림, SSO.

### D1 소개 README — 끝 (기록: `docs/sessions/D1.md`)
- **목표:** 저장소를 처음 본 사람(채용 담당 · 면접관)이 README 한 장으로 "무엇을 · 왜 · 어떻게 만들었고 · 무엇을 쟀는지" 를 3분 안에 알고, 직접 띄워 볼 수 있다.
- **고칠 것:** `README.md`(지금의 "작성 중" 안내와 TODO 주석을 없애고 새로 쓴다). 숫자 · 설명이 architecture 와 다르면 README 가 아니라 **보고에 적는다**(architecture 가 기준).
- **만들 것:** 없음. 캡처 그림은 사용자가 `docs/images/argocd.png` 로 넣는다(ADR-034). README 는 이 경로를 미리 가리킨다.
- **건드리지 말 것:** `docs/**`(읽기만), 코드 · 매니페스트 · 스크립트 · `.github/**`.
- **README 구성(한국어, 250줄 이내, 이 순서):**
  1. 제목 · 한 줄 소개 · 배지 없이 CI 상태 링크 하나(`actions` 페이지).
  2. **핵심 결과 세 줄:** KEDA 처리량 = 고정 2 의 3.2배 · CPU HPA 의 5.8배, CPU HPA 확장 0회(워커 CPU 최대 0.004 코어), KEDA 가 고정 12 처리량의 96% 를 pod-seconds 48% 로.
  3. **구성도:** mermaid flowchart 하나. 클라이언트 → gateway → Redis Stream → worker(KEDA) → 전역 슬롯 · 회로 차단 → 백엔드(모의 3 + 진짜 vLLM 1), 그리고 CI → GHCR → gitops 커밋 → Argo CD. architecture §1 · §2 · §16 을 줄인 것.
  4. **부하 결과(ADR-034):** §13 표를 그대로(숫자 바꾸지 않음) + `xychart-beta` 막대 그래프 두 개 — L1 처리량(고정 2 · CPU HPA · KEDA), L2 처리량과 pod-seconds(KEDA · 고정 12). 무효 런(L2 고정 2 · CPU HPA)은 그래프에 넣지 않고 한 줄로 이유를 적는다.
  5. **설계 판단 5개:** 각 2~3줄 + ADR 링크. 큐 기반 확장(§13, ADR-016 · 029), 전역 슬롯(ADR-008), 우선순위 폴백 + Redis 공유 회로 차단(ADR-009), CI 가 태그를 커밋하는 GitOps(ADR-032), 측정을 멈춘 판단(ADR-030).
  6. **실행 방법:** 준비물(OrbStack 내장 k8s, Docker, Go 1.27) → `scripts/deploy-local.sh local` → `curl` 한 번(모델 `llmgw-default`, 포트 18000) → GitOps 로 띄우기(`scripts/argocd.sh up` / `ui` / `down`, 둘을 같이 쓰지 않는다는 주의) → 부하(`scripts/loadtest.sh` 사용법은 architecture §15.5 링크) → 테스트(`go test -race ./...`, Redis 필요하면 `scripts/test-redis.sh`).
  7. **Argo CD 화면:** `![Argo CD](docs/images/argocd.png)` 와 한 줄 설명.
  8. **한계:** §14 의 주요 3개(급증 첫 60초 429 21%, 단일 노드, 진짜 vLLM 은 연결 확인만) + 링크.
  9. **문서 링크:** plan · architecture · decisions · progress · sessions.
- **지킬 것:** 공개 저장소 규칙(기기 이름 · IP · 이메일 · 키 · vLLM 주소 · 서빙 이름 없음). 모델 서버는 「모델 서버 PC」, 개발 머신은 「Mac 한 대」. 첫 프로젝트 포트(8080 · 9108 · 9109 · 9090 · 3000)를 안내에 쓰지 않는다.
- **검증:**
  1. README 의 상대 링크가 모두 존재하는 파일을 가리킨다(`docs/images/argocd.png` 하나만 예외로 보고) — 링크를 뽑아 `test -e` 로 확인한 출력.
  2. README 의 숫자가 architecture §13 · §16 과 같다 — 숫자마다 대조한 목록.
  3. "실행 방법" 명령을 적힌 그대로 돌린다: `deploy-local.sh local` → `curl` 200 → 앱 내리기, `argocd.sh up` → `Synced/Healthy` → `argocd.sh down`. 끝나면 앱 · Argo CD 모두 내려 둔다.
  4. 공개 규칙 검사: `grep -nE '192\.168|10\.[0-9]+\.|@|8080|9090|3000|9108|9109' README.md` 결과가 없거나 이유가 있는 줄뿐.
  5. mermaid 는 푸시 뒤 메인이 GitHub 화면에서 그려지는지 본다(`TODO(verify)`). 서브는 문법만 눈으로 점검.
- **범위 밖:** 영어 README, 배지 모음, 그림 파일 만들기, architecture · ADR 고치기.

## 여유 주간 — vLLM 보강: 스트리밍 (ADR-035 ~ 052, 리뷰: `docs/sessions/R3.md`)

### 순서와 병렬

```
R3 설계 리뷰(끝남, ADR-040 ~ 052)
  → {T16 전달 계약: queue · reply · slots · backend,  T17 모의 서버 SSE · openai}   (병렬: 패키지가 겹치지 않음)
  → {T18 워커 스트리밍 · 취소,  T19 게이트웨이 SSE · 취소}                         (병렬: worker 와 gateway)
  → T20 끝-끝 테스트 · k6 시나리오 · architecture 갱신
  → V4 스트리밍 측정 한 번
```

- **architecture.md 는 T20 이 한 번에 고친다.** T16 ~ T19 는 병렬이라 같은 파일을 고치면 부딪히므로, 각자 "바뀐 동작 · 새 설정 · 새 지표"를 보고에 표로 적는다(상시 규칙의 문서 갱신 의무를 이 단계에서만 T20 에 모은다). 코드 주석 · 테스트는 각자 쓴다.
- 1단계 「공통 규칙」(테스트 Redis · 검증 범위 · 시간 · 외부 패키지 · 지표)을 그대로 따른다. **검증은 `TEST_REDIS_ADDR` 를 준 채로 돌리고 `-v` 의 SKIP 수를 보고한다**(T19 교훈). 새 외부 패키지 없음, `go.mod` 를 건드리지 않는다.
- 진짜 vLLM 에는 부하를 주지 않는다(ADR-018 · 035). 진짜 vLLM 으로는 메인이 마지막에 스트림 한 번만 연결 확인한다.

### 전달 계약 (T16 이 만들고 T18 · T19 가 쓴다)

| 무엇 | 키 · 필드 | 규칙 |
| --- | --- | --- |
| 작업 형식 버전 (ADR-049) | 스트림 필드 `v`(없으면 1), `stream`("1" 이면 스트리밍) | `queue.JobVersion = 2`. `Job.Version`, `Job.Stream` 을 더한다. 게이트웨이는 항상 2 로 넣는다 |
| 응답 메시지 (ADR-037 · 040) | `replies:{파드}` 에 `RPUSH`, 분배기는 `BLPOP` | `reply.Reply` 에 `Kind`("" = 지금의 전체 응답, `chunk`, `end`, `abort`) · `Seq`(0 부터) · `Epoch`(= `Deliveries`) · `Chunk`(string, SSE `data:` 뒤의 내용 그대로) 를 더한다. 첫 조각(`Seq` 0)에 `Backend` · `Attempts` 를 싣는다. `abort` 는 `Chunk` 에 오류 JSON 을 싣는다 |
| 스트림 마커 (ADR-041) | `stream:{요청 id}` = epoch, 만료 `REPLY_TTL` | `Seq` 0 조각과 같은 파이프라인으로 쓴다 |
| 취소 키 (ADR-038 · 044 · 045) | `cancel:{요청 id}` = "1", 만료 `REQUEST_TIMEOUT + STREAM_MAX_DURATION` | 게이트웨이가 쓰고 워커가 읽는다 |
| 첫 조각 전 실패 (ADR-046) | 전체 응답(`Kind` "") | 지금과 같은 상태 코드 + JSON 오류. 게이트웨이는 스트림 요청에도 JSON 으로 답한다 |
| 첫 조각 뒤 실패 (ADR-052) | `abort` | 게이트웨이는 `data: {"error":{"message":"…","type":"upstream_error","code":"stream_interrupted"}}` 한 줄 뒤 `[DONE]` 없이 닫는다 |

**게이트웨이 수신 규칙(`reply.StreamState`, 순수 로직):** 처음 받은 메시지의 epoch 를 기준으로 한다. 더 낮은 epoch 는 버린다(옛 워커). 더 높은 epoch 는 `abort` 만 받아들인다(회수한 워커가 마커를 보고 보낸 것). 같은 epoch 에서 `Seq` 가 기대값보다 작으면 중복이라 버리고, 크면 누락이라 `abort`(`stream_interrupted`)로 끝낸다.

### T16 전달 계약 (`internal/{queue,reply,slots,backend}`)

- **선행:** 없음(T17 과 병렬).
- **목표:** 위 「전달 계약」을 코드로 만든다. 이 패키지들을 쓰는 워커 · 게이트웨이의 동작은 바꾸지 않는다(컴파일은 계속 되게).
- **고칠 것:**
  - `queue`: `Job.Version` · `Job.Stream` 과 인코딩(`v`, `stream`). `v` 가 없으면 1. 디코딩 실패로 버리는(`drop`) 규칙에 버전을 넣지 않는다(높은 버전은 정상 디코딩해 돌려주고 판단은 워커가 한다).
  - `reply`:
    - `Push` 를 `RPUSH` 로 바꾼다(ADR-040). 기존 테스트의 순서 기대가 있으면 고친다.
    - `PushChunk(ctx, rdb, prefix, pod, r Reply, ttl)`: 일반 `Pipeline`(트랜잭션 아님)으로 `RPUSH` + `EXPIRE`, `Seq` 0 이면 마커 `SET stream:{id} epoch EX ttl` 도 같은 파이프라인에.
    - `StreamStarted(ctx, rdb, prefix, id) (bool, error)`(마커 확인), `SetCancel(ctx, rdb, prefix, id, ttl)`, `Cancelled(ctx, rdb, prefix, id) (bool, error)`.
    - 분배기: `RegisterStream(id, buf int) (<-chan Reply, func())`. 스트림 대기자는 `end` · `abort` · 전체 응답을 받을 때 등록을 푼다. 보내기는 논블로킹이며, 채널이 가득 차면 등록을 풀고 채널을 닫는다(보내는 쪽은 `Run` 고루틴 하나뿐이라 안전). 받는 쪽은 "끝 메시지 없이 닫힘"을 넘침으로 본다. 기존 `Register`(버퍼 1) 동작은 그대로.
    - 지표: `llmgw_gateway_orphan_chunks_total`(대기자 없는 조각 · 끝 메시지), `llmgw_gateway_dispatcher_pops_total`(꺼낸 메시지 수, ADR-048), `llmgw_gateway_stream_overflow_total`. 기존 orphan 카운터는 전체 응답만 센다.
    - `StreamState`: 위 수신 규칙. 결과는 `deliver` · `drop` · `abort` 셋 중 하나.
  - `slots`: `Renew(ctx, name, token) (bool, error)` — 그 토큰이 아직 있을 때만 만료를 지금 + 임대 길이로 늘린다(없으면 false). 원자적으로(Lua 또는 `ZADD XX`).
  - `backend`: `ChatStream(ctx, b, body) (*Stream, status int, errBody []byte, err error)`. 2xx 가 아니면 `Chat` 처럼 본문을 읽어 `errBody` 로 돌려주고, 2xx 면 `*Stream` 을 돌려준다. `Stream.Next() (data string, err error)` 는 SSE `data:` 줄 하나의 내용을 돌려주고, `[DONE]` 이면 `io.EOF`, `[DONE]` 없이 끝나면 `ErrStreamBroken`. 줄 길이 상한(예: 1MB) 을 넘으면 오류. `Close()` 는 본문을 닫는다. 요청 본문 · 헤더 · 모델 치환은 `Chat` 과 같다.
- **건드리지 말 것:** `internal/{worker,gateway,mockllm,openai,e2e}`, `cmd/**`, `deploy/**`, `docs/architecture.md`.
- **검증 조건 (`TEST_REDIS_ADDR` 필요):**
  1. `go test -race ./internal/queue/... ./internal/reply/... ./internal/slots/... ./internal/backend/...` · `go vet` · `gofmt -l` 깨끗. 그리고 `go build ./...` 가 된다(쓰는 쪽이 깨지지 않음).
  2. 순서: 같은 파드에 `PushChunk` 로 조각 5개 + `end` → 분배기가 `Seq` 0 ~ 4, `end` 순서로 넘긴다. `Push` 두 번 → 넣은 순서대로 나온다.
  3. 마커: `Seq` 0 을 넣으면 `StreamStarted` true, `Seq` 1 만 넣으면 false. 만료가 걸려 있다(`TTL > 0`).
  4. 분배기 넘침: 버퍼 2 인 스트림 대기자에 조각 5개 → 채널이 닫히고 넘침 카운터 1, 같은 파드의 다른 대기자(비스트리밍)는 막히지 않고 자기 응답을 받는다.
  5. `StreamState` 표 테스트: 정상 순서 · 중복(`Seq` 작음) · 누락(`Seq` 큼) · 낮은 epoch · 높은 epoch 의 `chunk`(버림) · 높은 epoch 의 `abort`(받음).
  6. `Renew`: 짧은 임대(수백 ms)로 Acquire → 주기적으로 Renew 하는 동안 다른 Acquire 가 그 슬롯을 못 가져감, Renew 를 멈추면 `Eventually` 가져감. Release 뒤 Renew 는 false.
  7. `ChatStream`(httptest): 정상 SSE → `Next` 가 조각들 뒤 `io.EOF`. `[DONE]` 없이 닫힘 → `ErrStreamBroken`. 500 → `errBody` 와 상태. 빈 줄 · `:` 주석 줄은 건너뛴다.
  8. 큐: `Stream` · `Version` 왕복. `v` 없는 옛 항목을 직접 `XADD` 해 읽으면 `Version` 1.
- **범위 밖:** 워커 · 게이트웨이의 사용, 모의 서버, 문서.

### T17 모의 서버 SSE · openai (`internal/{mockllm,openai}`)

- **선행:** 없음(T16 과 병렬).
- **목표:** `mockllm` 이 vLLM 처럼 SSE 로 답하고, 첫 조각 뒤 끊김 · 멈춤을 주입할 수 있다. `openai` 가 `stream: true` 를 받아들인다.
- **고칠 것:**
  - `openai`: 검증에서 `stream: true` 거절을 없앤다(`stream_options` 는 그대로 통과). 조각용 `RewriteModel(data []byte, model string) ([]byte, error)` — 최상위 `"model"` 값만 바꾸고, 조각마다 `map` 을 만들지 않는다(R3 13번). 조각 · 오류 이벤트 모양을 담는 타입(`ChatChunk` 등)이 필요하면 여기에 둔다.
  - `mockllm`: `stream: true` 이면 `Content-Type: text/event-stream` 으로 ① 기본 지연 + 지터 뒤 role 조각(내용 없음) ② 토큰마다 `MOCK_PER_TOKEN_MS` 간격으로 내용 조각 ③ `finish_reason` 조각 ④ `stream_options.include_usage` 면 usage 조각 ⑤ `data: [DONE]`. 조각마다 `Flush`. 동시 한도 · `inflight` 는 스트림이 끝날 때까지 쥔다. 클라이언트가 끊으면 바로 멈추고 지금처럼 코드 499 로 센다. 대기는 기존 주입 가능한 `wait` 를 써 테스트가 결정적이게.
  - 장애 주입 `PUT /admin/fault` 에 `stream_break_after`(N 번째 조각 뒤 연결을 끊음: `panic(http.ErrAbortHandler)`) · `stream_stall_after`(N 번째 조각 뒤 클라이언트가 끊을 때까지 멈춤)를 더한다(0 또는 없음 = 끔). `fail_rate` 는 첫 조각 전에만 작동한다.
- **건드리지 말 것:** `internal/{queue,reply,slots,backend,worker,gateway,e2e}`, `cmd/**`, `deploy/**`, `docs/architecture.md`.
- **검증 조건:**
  1. `go test -race ./internal/mockllm/... ./internal/openai/...` · `go vet` · `gofmt -l` 깨끗.
  2. 스트림 순서: role → 내용 N 개 → finish → (요청 시) usage → `[DONE]`. 내용을 이으면 비스트리밍 응답의 내용과 같다.
  3. 시간(주입 대기): 첫 조각 전 대기 1번, 조각 사이 대기 N 번이 기록된다.
  4. `stream_break_after=2` → 조각 2개 뒤 `[DONE]` 없이 연결이 끊긴다. `stream_stall_after=2` → 조각 2개 뒤 아무것도 안 오고, 클라이언트가 끊으면 핸들러가 끝나 `inflight` 가 0 이 된다.
  5. 동시 한도 1 에서 스트림 하나가 도는 동안 두 번째 요청은 429.
  6. `RewriteModel` 표 테스트: 최상위 `model` 만 바뀜(본문 안의 `"model"` 문자열은 그대로), `model` 없는 조각은 그대로, 깨진 JSON 은 오류.
- **범위 밖:** 게이트웨이 · 워커, 문서.

### T18 워커 스트리밍 · 취소 · 슬롯 갱신 (`internal/worker`, `cmd/worker`)

- **선행:** T16 · T17 커밋.
- **목표:** 워커가 스트림 작업을 조각 단위로 전달하고, 취소 · 워커 죽음 · 시간 제한을 ADR-041 ~ 045 대로 처리한다. 비스트리밍 동작은 취소와 슬롯 갱신 말고는 그대로.
- **새 설정(시작 때 검증):** `STREAM_IDLE_TIMEOUT`(10s) · `STREAM_MAX_DURATION`(35s) · `SLOT_LEASE`(15s) · `CANCEL_POLL_INTERVAL`(1s). 검증: `SLOT_LEASE ≥ 2 × HEARTBEAT_INTERVAL`, `STREAM_MAX_DURATION + 5s ≤ SHUTDOWN_TIMEOUT`, `STREAM_IDLE_TIMEOUT < STREAM_MAX_DURATION`. 슬롯 임대는 이제 `ATTEMPT_TIMEOUT + 5s` 가 아니라 `SLOT_LEASE` 다.
- **처리 순서:**
  1. 읽은 작업의 `Version > queue.JobVersion` 이면 처리하지 않고 하트비트도 돌리지 않은 채 돌아간다(ADR-049). 결과 `unsupported_version`.
  2. 바로 `Cancelled` 를 한 번 확인 → 있으면 `Done`, 결과 `cancelled`, `phase="queued"`.
  3. `Stream` 이고 `Deliveries > 1` 이고 `StreamStarted` 면: 다시 생성하지 않고 `abort`(epoch = `Deliveries`)를 넣고 `Done`, 결과 `stream_broken`(ADR-041).
  4. 작업마다 감시 고루틴: `CANCEL_POLL_INTERVAL` 마다 `Cancelled` → 있으면 작업 ctx 를 원인(`errCancelled`)과 함께 취소. 하트비트는 쥐고 있는 슬롯이 있으면 `Renew` 도 한다(ADR-043). 하트비트로 소유권을 잃은 취소(지금의 `abandoned`)와 구분한다.
  5. 취소된 작업은 응답을 넣지 않고 슬롯을 돌려준 뒤 `Done`(XACK + XDEL). `abandoned` 처럼 남겨 두지 않는다. 회로에 실패로 세지 않는다.
- **스트림 시도:** 후보 · 슬롯 · 폴백 루프는 지금과 같고 `Chat` 대신 `ChatStream` 을 부른다.
  - 첫 조각까지: 시간 상한 `min(ATTEMPT_TIMEOUT, 마감까지 남은 시간)`. 이 구간의 실패 · 타임아웃만 지금처럼 폴백하고 회로 실패로 센다(마감 때문에 잘린 타임아웃은 지금처럼 빼고).
  - 첫 조각을 받으면 폴백하지 않는다. 조각마다 `PushChunk`(`Seq` 0 에 `Backend` · `Attempts`, epoch = `Deliveries`). 조각 사이 `STREAM_IDLE_TIMEOUT`, 백엔드 호출 시작부터 `STREAM_MAX_DURATION` 상한. 작업 마감(`deadline_ms`)은 첫 조각 뒤에는 자르지 않는다(ADR-042).
  - 끝: `io.EOF` → `end`(순번은 마지막 조각 `Seq` + 1, T16 의 수신 규칙). `ErrStreamBroken` · 읽기 오류 → `abort` + 회로 실패. 무소식 · 전체 상한 → `abort`, 회로 실패 아님. 취소 → 넣지 않음. 어느 경우든 슬롯을 돌려주고 `Done`.
  - `PushChunk` 가 실패하면 그 스트림을 멈추고 작업을 남긴다(회수되면 3번 규칙으로 `abort`).
- **지표:** `llmgw_worker_stream_ttft_seconds{backend}`(백엔드 호출 → 첫 조각, ADR-047, 버킷 0.05 ~ 30s) · `llmgw_worker_stream_chunks_total{backend}` · `llmgw_worker_stream_redis_pushes_total`(ADR-039) · `llmgw_worker_cancelled_total{phase}`(`queued` · `waiting`(첫 조각 전) · `streaming`) · `llmgw_worker_jobs_total{outcome}` 에 `cancelled` · `stream_broken` · `unsupported_version` 추가.
- **건드리지 말 것:** `internal/{queue,reply,slots,backend,mockllm,openai,gateway,e2e}`(T16 · T17 의 API 가 모자라면 고치지 말고 보고), `deploy/**`, `docs/architecture.md`.
- **검증 조건 (`TEST_REDIS_ADDR` 필요, 백엔드는 `mockllm` 을 httptest 로 띄움):**
  1. `go test -race ./internal/worker/... ./cmd/worker/...` · `go vet` · `gofmt -l` 깨끗.
  2. 정상 스트림: 응답 List 에 `Seq` 0 ~ N 조각 + `end`, 마커가 생김, 작업 `Done`, 슬롯 0.
  3. 첫 조각 전 폴백: 1등급 `fail_rate=1` → 2등급으로 스트림, `Attempts` 2.
  4. 첫 조각 뒤 끊김(`stream_break_after=2`): 조각 2개 + `abort`, 폴백 없음, 회로 실패 +1.
  5. 무소식(`stream_stall_after=2`, 짧은 `STREAM_IDLE_TIMEOUT`): `abort`, 회로 실패 0, 슬롯 0.
  6. 취소 세 구간: 큐에서(작업을 넣기 전에 취소 키) · 첫 조각 전(긴 기본 지연) · 스트리밍 중 — 각각 `CANCEL_POLL_INTERVAL` 몇 번 안에 백엔드 요청이 끝나고(`mockllm` inflight 0), 슬롯 0, 작업 `Done`, `cancelled_total{phase}` +1, 회로 실패 0.
  7. 비스트리밍 취소: 처리 중 취소 키 → 응답 없이 `Done`, 결과 `cancelled`.
  8. 워커 죽음: 마커를 미리 둔 작업을 `Deliveries` 2 로 회수하게 해 → 백엔드를 부르지 않고 `abort`(epoch 2) + `Done`.
  9. 슬롯 갱신: 짧은 `SLOT_LEASE` 보다 긴 스트림 동안 그 백엔드의 슬롯 수가 줄지 않는다(다른 Acquire 가 한도를 넘지 못함).
  10. 높은 버전 작업은 처리되지 않고 PEL 에 남는다.
  11. 기존 워커 테스트 회귀 없음.
- **범위 밖:** 게이트웨이, 묶어 보내기(ADR-039), 문서.

### T19 게이트웨이 SSE · 취소 (`internal/gateway`, `cmd/gateway`, `deploy/base/gateway.yaml`)

- **선행:** T16 · T17 커밋(T18 과 병렬).
- **목표:** 게이트웨이가 `stream: true` 를 받아 SSE 로 흘려보내고, 응답을 끝까지 받지 못하고 나가면 취소 키를 남긴다(스트리밍 · 비스트리밍 모두).
- **고칠 것:**
  - T17 뒤 메인이 넣은 임시 거절(`gateway.go` 의 `TODO(T19)`)을 지우고, 그 거절을 기대하던 `TestClientErrors/stream` 을 새 동작에 맞게 바꾼다.
  - `statusWriter` 에 `Unwrap() http.ResponseWriter`(R3 3번). 스트림 핸들러는 `http.NewResponseController` 로 `Flush` · `SetWriteDeadline` 을 쓴다.
  - 작업은 항상 `Version` 2, 스트림이면 `Stream` true 로 넣는다.
  - 스트림 요청: `RegisterStream(id, 256)`. 첫 메시지까지는 지금처럼 `REQUEST_TIMEOUT` 마감 · 504.
    - 첫 메시지가 전체 응답이면 지금처럼 상태 코드 + JSON 으로 답한다. (옛 워커가 스트림 작업을 처리해 200 전체 응답이 오면 본문을 그대로 `text/event-stream` 으로 쓴다 — ADR-049 의 한 번뿐인 섞임.)
    - 첫 메시지가 조각이면 `200`, `Content-Type: text/event-stream`, `Cache-Control: no-cache`, `X-LLMGW-Backend` · `X-LLMGW-Attempts` 를 쓰고 `data: <RewriteModel 한 조각>\n\n` 뒤 `Flush`.
    - 이후 `StreamState` 로 거른다. 조각 사이 `STREAM_IDLE_TIMEOUT`(10s) · 전체 `STREAM_MAX_DURATION + 5s` 를 넘거나, 쓰기 마감(`SetWriteDeadline`, 조각마다 10s)을 넘거나, 채널이 끝 메시지 없이 닫히면(넘침) 오류 줄을 쓰고 닫는다. `end` → `data: [DONE]\n\n`. `abort` → 그 오류 줄을 쓰고 `[DONE]` 없이 닫는다.
  - 취소: 핸들러가 끝 메시지(전체 응답 · `end` · `abort`)를 받지 못하고 나가면 `defer` 로 `SetCancel` 을 `context.WithoutCancel` + 1s 타임아웃으로 보낸다(클라이언트 끊김 · 504 · 쓰기 오류 · 넘침 · 무소식). 만료 `REQUEST_TIMEOUT + STREAM_MAX_DURATION`.
  - 새 설정: `STREAM_IDLE_TIMEOUT`(10s) · `STREAM_MAX_DURATION`(35s). 종료 상한을 `REQUEST_TIMEOUT + STREAM_MAX_DURATION + 5s` 로 바꾸고, `deploy/base/gateway.yaml` 의 `terminationGracePeriodSeconds` 를 그에 `SHUTDOWN_DELAY` 와 여유를 더한 값(기본값이면 110)으로, 두 Deployment 의 환경변수도 맞춘다(ADR-042 의 따름 변경: 게이트웨이는 첫 조각까지 + 스트림 전체를 쥔다).
  - 지표: `llmgw_gateway_stream_ttft_seconds`(요청 받음 → 첫 조각 `Flush`, ADR-047) · `llmgw_gateway_stream_inter_chunk_seconds` · `llmgw_gateway_stream_duration_seconds` · `llmgw_gateway_streams_total{result}`(`done` · `upstream_error` · `client_cancel` · `timeout` · `idle_timeout` · `overflow`) · `llmgw_gateway_stream_chunks_total` · `llmgw_gateway_cancels_sent_total`. 버킷은 스트림 시간 제한에 맞춘다.
- **건드리지 말 것:** `internal/{queue,reply,slots,backend,mockllm,openai,worker,e2e}`(API 가 모자라면 보고), `deploy/` 의 다른 파일, `docs/architecture.md`.
- **검증 조건 (`TEST_REDIS_ADDR` 필요, 워커 대신 테스트가 응답 List 에 메시지를 직접 넣는다):**
  1. `go test -race ./internal/gateway/... ./cmd/gateway/...` · `go vet` · `gofmt -l` 깨끗. `kubectl kustomize deploy/overlays/local` 오류 없음.
  2. 정상: 조각 3개 + `end` → 클라이언트가 헤더 `text/event-stream` · `X-LLMGW-Backend`, `data:` 3줄 + `[DONE]` 을 순서대로 받고, 조각마다 바로 받는다(다음 조각을 넣기 전에 앞 조각이 클라이언트에 도착 — `Flush` 확인). `model` 이 `MODEL_NAME` 으로 바뀜.
  3. 첫 조각 전 실패(전체 응답 429 · 502) → 같은 상태 코드 + JSON.
  4. `abort` → 오류 줄 뒤 `[DONE]` 없이 끝남, `streams_total{result="upstream_error"}`.
  5. 무소식(짧은 `STREAM_IDLE_TIMEOUT`) → 오류 줄로 닫히고 취소 키가 생김.
  6. 클라이언트 끊김(스트림 · 비스트리밍 각각) → 취소 키가 `Eventually` 생기고 만료가 걸려 있음.
  7. 중복 `Seq` · 낮은 epoch 조각은 버려지고, 높은 epoch `abort` 는 받아들여진다.
  8. 기존 게이트웨이 테스트 회귀 없음.
- **범위 밖:** 워커, 끝-끝 테스트, 문서.

### T20 끝-끝 테스트 · k6 시나리오 · architecture 갱신 (`internal/e2e`, `deploy/loadtest/k6`, `docs/architecture.md`, `README.md` 의 해당 줄)

- **선행:** T18 · T19 커밋.
- **목표:** 프로세스 안에서 게이트웨이 · 워커 · 모의 서버를 함께 돌려 스트리밍 전체를 확인하고, 부하 시나리오를 더하고, 문서를 한 번에 맞춘다.
- **고칠 것:**
  - `internal/e2e`: 아래 검증 2 ~ 7 의 테스트.
  - `deploy/loadtest/k6/scenarios.js`: 시나리오 `stream`(요청 본문 `stream: true`). 판정은 `http_req_waiting`(= TTFT, ADR-051) · `http_req_receiving` · 본문 `data:` 줄 수 · `[DONE]` 이 있는 비율. 도착률 · VU 는 스트림 길이에 맞게 다시 계산해 주석으로 남긴다. 기존 시나리오는 그대로.
  - `docs/architecture.md`: §2 · §2.1(스트림 응답 · 오류 표 · 헤더), §3(작업 필드 · 버전 · 처리 순서 · 취소 · 마커), §4(조각 · `RPUSH` · 넘침 · 수신 규칙), §5(임대 · 갱신, `// yagni:` 문구 교체), §6(첫 조각 기준 폴백 · 회로), §7(모의 SSE · 새 장애 주입), §8(새 설정), §9(새 지표), §10(게이트웨이 종료 유예), §14(한계: 큐에서 취소된 작업의 XLEN(ADR-050) · 게이트웨이 파드가 죽으면 워커는 스트림 상한까지 생성 · 이번 한 번의 섞인 버전 배포(ADR-049)). T16 ~ T19 보고의 표를 근거로 쓴다.
  - `README.md`: "스트리밍 미지원" 같은 문장이 있으면 지금 동작에 맞게 한두 줄만 고친다(숫자 · 구조는 그대로).
- **건드리지 말 것:** `internal/` 의 e2e 밖 코드(문제가 보이면 보고), `deploy/` 의 k6 밖, `docs/decisions.md`.
- **검증 조건:**
  1. `go vet ./...` · `go test -race ./...`(`TEST_REDIS_ADDR` 있을 때) 깨끗.
  2. 끝-끝 정상: 실제 HTTP 클라이언트로 스트림 → 조각 순서 · `[DONE]` · 내용이 비스트리밍 응답과 같음.
  3. 끝-끝 폴백: 1등급 실패 → 2등급으로 스트림, 헤더 `X-LLMGW-Attempts: 2`.
  4. 끝-끝 끊김: `stream_break_after` → 클라이언트가 오류 줄을 받고 `[DONE]` 없음.
  5. 끝-끝 취소: 클라이언트가 스트림 도중 연결을 끊음 → 2초 안에 모의 서버 inflight 0, 슬롯 0, 작업 `Done`.
  6. 끝-끝 워커 죽음: 스트리밍 중인 워커의 ctx 를 끊어(하트비트 멈춤) 회수되게 함 → 클라이언트가 오류 줄로 끝나고 조각 중복이 없음.
  7. 비스트리밍 회귀: 기존 e2e 그대로 통과.
  8. `node --check` 가 없으면 k6 이미지로 `k6 inspect deploy/loadtest/k6/scenarios.js` 가 오류 없음(보고에 명령).
  9. architecture 의 새 설정 · 지표 이름이 코드와 같다 — `grep` 으로 대조한 목록.
- **범위 밖:** 클러스터 측정(V), 묶어 보내기 · `BLMPOP`(측정 뒤).

### V4 스트리밍 측정 한 번 (클러스터, 모의 백엔드만)

> 번호 V4 는 2단계의 「V4 L3 · L4 · L5 — 하지 않음」 과 겹치지만, 그것은 세션을 띄우지 않은 계획 이름이라 이 측정이 V4 세션이다.

- **선행:** T20 커밋과 푸시(CI 이미지). `scripts/loadtest.sh` 가 `STREAM`(길이 240s)을 받도록 먼저 고친다(T20 범위 밖 발견). 메인이 시작 직전에 클러스터를 켜도 되는지 사용자에게 묻는다.
- **목표:** KEDA 구성에서 `stream` 시나리오를 한 번 돌려 TTFT(게이트웨이 · 워커) · 조각 간격 · 취소 없음 · Redis 명령 수 · 분배기 처리량을 숫자로 남긴다. ADR-039 · 048 의 "측정 뒤 결정" 에 답할 숫자다.
- **보고할 숫자:** k6 `http_req_waiting` p50/p95, 게이트웨이 · 워커 TTFT p50/p95 와 그 차이, 조각 간격 p95, `streams_total` 결과별, `stream_redis_pushes_total` 의 초당 값, `dispatcher_pops_total` 의 초당 값, Redis CPU, 워커 수 변화.
- **끝나면:** 앱 · 관측 · KEDA 를 내린다(상시 규칙 9). 진짜 vLLM 은 이 측정에 쓰지 않는다.

## 여유 주간 — vLLM 보강: 지표 기반 분배 (ADR-053 ~ 068, 조사 `docs/sessions/S1.md`, 리뷰 `docs/sessions/R4.md`)

### 순서와 병렬

```
계약 internal/slots/load.go (메인, 끝)
  → T21 모의 서버 ∥ T22 수집기 ∥ T23 점수 선택 · 워커      (파일이 겹치지 않음)
  → T24 배포 · 이미지 · 부하 ∥ T25 e2e · architecture     (파일이 겹치지 않음)
  → V5 비교 측정(각 1번) → 메인: 진짜 vLLM 지표 읽힘 확인(채팅 요청 없음)
```

공통 규칙(모든 T): Redis 를 쓰는 테스트는 `scripts/test-redis.sh up` 뒤 `TEST_REDIS_ADDR=localhost:16379` 로 돌리고 **PASS · SKIP 수를 보고**한다(SKIP 0 이 기준). 시간 · 동시성은 주입한 시계 · 채널로 결정적으로(`time.Sleep` 금지). 진짜 vLLM 주소 · 서빙 이름은 로그 · 오류 · 지표 라벨에 절대 넣지 않는다. 문서(architecture.md)는 **T25 만** 고친다 — T21 ~ T24 는 보고에 "architecture 에 적을 것"을 목록으로 남긴다.

### 계약 — `internal/slots/load.go` (메인이 만듦, 고치지 않는다)
- 키 `<prefix>load:<backend>` 해시: `waiting`(정수 ≥ 0, 라벨 집합 합) · `kv`(0 ~ 1 실수, 라벨 집합 최댓값) · `used`(쓸 때의 슬롯 임대 수 `ZCARD`) · `at`(Redis `TIME` ms) · `max_age`(ms, 수집 주기 × 3). 키 TTL = `max_age`.
- 없는 키 · 없는 필드 · 숫자가 아님 · NaN/Inf · 범위 밖 · `now − at > max_age` → 그 백엔드는 "지표 없음".
- 슬롯 키는 `SlotKey(prefix, name)`(지금의 `<prefix>slots:<name>` 와 같다).

### T21 모의 서버 대기열 · vLLM 흉내 지표 (`internal/mockllm`, `cmd/mockllm`) — ADR-059 · 061
- **목표:** 설정으로 켜는 대기열과 진짜 vLLM 0.35.0 과 같은 이름의 지표 세 개.
- **대상 파일:** 고칠 것 `internal/mockllm/{mockllm.go,mockllm_test.go,stream_test.go}`, `cmd/mockllm/main.go`. 건드리지 말 것: 그 밖 전부(특히 `deploy/`, `docs/`).
- **입력(환경변수):** `MOCK_QUEUE_MAX`(기본 0, 0 ~ 256), `MOCK_KV_CAPACITY_TOKENS`(기본 4096, ≥ 1).
- **동작:**
  1. `MOCK_QUEUE_MAX = 0` 이면 지금 코드 경로를 **그대로** 탄다(분기만 추가, 기존 테스트 무변경 통과).
  2. 양수면 처리 중 수가 `MOCK_MAX_CONCURRENCY` 이상일 때 대기열(길이 상한 `MOCK_QUEUE_MAX`)에 들어가 자리가 나면 처리한다(먼저 온 순서). 대기열도 차면 429(지금과 같은 본문). 대기 중 요청 컨텍스트가 끝나면 대기열에서 빠지고 지표 `code="499"` 로 센다. 대기 시간은 지연(TTFT)에 더해진다.
  3. 처리 중 · 대기 카운터를 나눈다. `llmgw_mock_inflight` 는 **처리 중**만(지금 뜻 유지).
  4. 새 지표(`llmgw_` 규칙의 의도한 예외 — 진짜 vLLM 과 같은 이름, 코드에 주석): `vllm:num_requests_running`(gauge, 처리 중), `vllm:num_requests_waiting`(gauge, 대기 중), `vllm:kv_cache_usage_perc`(gauge) = `min(1, Σ 처리 중 요청의 (프롬프트 토큰 + 지금까지 보낸 출력 토큰) / MOCK_KV_CAPACITY_TOKENS)`. 출력 토큰은 스트림 조각 · 비스트림 지연 진행에 맞춰 늘린다(받는 순간 다 예약하지 않는다 — R4 지적 14 의 왜곡 방지). 요청이 어떻게 끝나든(정상 · 취소 · 끊김 · 오류) `defer` 로 되돌린다. 라벨은 붙이지 않는다.
- **검증:**
  1. `go test -race -count=3 ./internal/mockllm/...` 통과 — 기존 테스트는 고치지 않고 통과해야 한다(고쳤다면 이유를 보고).
  2. 새 표 주도 테스트: 대기열 0 → 즉시 429 / 대기열 2 · 동시 1 → 둘째 · 셋째는 대기, 넷째 429 / 대기 중 취소 → 대기 수 줄고 `499` / 대기 후 처리 순서 / 지표 세 개의 값(처리 중 · 대기 · KV 가 출력 진행에 따라 늘고 끝나면 0) / KV 상한 1. 동시성은 채널 · 게이트로 결정적으로.
  3. `go vet ./...` · `gofmt -l .` 빈 출력.
- **범위 밖:** 수집기, 배포 매니페스트, 문서.

### T22 수집기 (`cmd/collector`, `internal/collector`, `internal/slots/store.{go,lua}`, `internal/backend`) — ADR-055 · 056 · 058 · 062 · 066
- **목표:** 백엔드마다 `/metrics` 를 읽어 계약대로 Redis 에 쓰는 바이너리.
- **대상 파일:** 만들 것 `cmd/collector/main.go`, `internal/collector/{collector.go,parse.go,*_test.go}`, `internal/slots/{store.go,store.lua,store_test.go}`. 고칠 것 `internal/backend`(설정 필드 · URL 벗기기 공개). 건드리지 말 것 `internal/slots/{load.go,acquire.lua,slots.go,slots_test.go}`(T23 · 계약), `internal/worker`, `deploy/`, `Dockerfile`, `docs/`.
- **설정(환경변수):** `BACKENDS`(워커와 같은 JSON · `url_env`/`model_env` 그대로), `REDIS_ADDR`, `LISTEN_ADDR`(기본 `:8001`, 지표 · `/healthz`), `COLLECT_INTERVAL`(기본 500ms), `COLLECT_TIMEOUT`(기본 = 주기 × 0.8). 백엔드 항목에 선택 필드 `metrics_interval`(Go duration 문자열, 그 백엔드만 주기 덮어쓰기) — `internal/backend` 의 파서에 더해 워커 · 게이트웨이가 이 필드로 시작에 실패하지 않게 한다(`DisallowUnknownFields`). 시작 검증: 모든 백엔드에서 타임아웃 < 주기, 주기 ≥ 100ms. 실패하면 종료.
- **동작:**
  1. 백엔드마다 고루틴 하나 + 주입 가능한 ticker. `GET {url}/metrics`(본문 `io.LimitReader` 4 MiB, 컨텍스트 타임아웃).
  2. 파서(표준 라이브러리): `#` 줄 무시, 지표 이름은 첫 `{` 또는 공백까지 **정확 일치**(`vllm:num_requests_waiting_by_reason` 와 겹치지 않게), 값은 마지막 `}` 뒤(라벨 없으면 이름 뒤) 첫 토큰. 라벨은 해석하지 않는다(서빙 이름을 읽지 않음). NaN · ±Inf · 음수 → 버림. `waiting` 은 합, `kv` 는 최댓값을 [0, 1] 로 자름.
  3. 둘 다 얻으면 `slots.StoreLoad(ctx, prefix, name, waiting, kv, maxAge)` — `store.lua` 하나로 원자적으로: 그 백엔드 슬롯 키의 만료 임대 정리 → `used = ZCARD` → `HSET waiting kv used at max_age` → `PEXPIRE max_age`. 하나라도 없거나 실패하면 **쓰지 않는다**(키가 스스로 만료).
  4. 오류 로그 · 지표에는 백엔드 이름만. HTTP 오류는 `internal/backend` 의 URL 벗기기 함수(지금 비공개 `doError` 의 로직을 공개 함수로)로 감싸고, 파서 오류에는 줄 원문을 넣지 않는다.
  5. 자기 지표: `llmgw_collector_scrapes_total{backend,result=ok|error|missing}`, `llmgw_collector_scrape_seconds{backend}`(히스토그램), `llmgw_collector_load{backend,metric=waiting|kv}`(마지막으로 쓴 값).
  6. `SIGTERM` → 고루틴 정리 후 종료.
- **검증:**
  1. `TEST_REDIS_ADDR=localhost:16379 go test -race -count=3 ./internal/collector/... ./internal/slots/... ./internal/backend/...` 통과, SKIP 0.
  2. 파서 표 주도 테스트: 라벨 여럿(합 · 최댓값), `_by_reason` · `_created` 이 섞임, 이름만 접두사가 같은 지표, 타임스탬프 토큰, NaN/Inf/음수, kv 1.7 → 1, 지표 없음, 4 MiB 넘는 본문.
  3. `StoreLoad` 테스트: 해시 다섯 필드 · TTL ∈ (0, max_age] · 만료 임대는 `used` 에 안 셈.
  4. 수집기 테스트(`httptest`): 정상 → 해시 · 지표, 500 · 느림(타임아웃) · 지표 없음 → 쓰지 않고 `result` 별 카운트.
  5. **비밀 유출 테스트:** 백엔드 URL 과 서빙 이름 라벨에 표식 문자열(예 `SECRET-HOST-1`, `SECRET-MODEL-1`)을 넣고 연결 거부 · 500 · 깨진 본문을 일으킨 뒤, 캡처한 로그 전체와 `/metrics` 출력에 표식이 **0번** 나온다.
  6. 워커 · 게이트웨이가 `metrics_interval` 가 든 BACKENDS 로 시작한다(`internal/backend` 테스트).
  7. `go vet ./...` · `gofmt -l .` 빈 출력.
- **범위 밖:** Dockerfile · 매니페스트(T24), 문서(T25).

### T23 점수 선택 · 워커 설정 (`internal/slots/{acquire.lua,slots.go,slots_test.go}`, `internal/worker`, `cmd/worker`) — ADR-054 · 057 · 062 · 063 · 067
- **목표:** `acquire.lua` 가 같은 계층 안에서 점수로 고르고, 지표가 없으면 지금과 똑같이 고른다.
- **대상 파일:** 고칠 것 `internal/slots/{acquire.lua,slots.go,slots_test.go}`, `internal/worker/*.go`(테스트 포함), `cmd/worker/main.go`. 건드리지 말 것 `internal/slots/{load.go,store.*}`, `internal/collector`, `internal/mockllm`, `deploy/`, `docs/`.
- **Lua 입력:** `KEYS[1..N]` = `SlotKey`, `KEYS[N+1..2N]` = 같은 순서의 `LoadKey`(N = `#KEYS / 2`). `ARGV[1]` 임대 ms, `ARGV[2]` 토큰, `ARGV[3]` 모드(`0` slots · `1` score), `ARGV[4..6]` 가중치 a · b · c, `ARGV[7..]` 후보별 (tier, limit) 쌍. 반환 `{index, scored}`(index 0 = 없음, scored 0 | 1).
- **Lua 순서:**
  1. 지금처럼 만료 임대 정리, `used_i = ZCARD`, `free_i = limit_i − used_i`.
  2. `free > 0` 인 후보 중 가장 낮은 계층 T. 없으면 `{0, 0}`.
  3. 모드가 slots 이거나, T 의 `free > 0` 후보 중 하나라도 지표 없음(계약의 조건 — `HMGET` 의 `false` · 숫자 아님 · NaN · 범위 밖 · 낡음을 모두 검사, 오류를 내지 않는다) → 지금과 **똑같이** `free` 최대, 동점은 설정 순서, `scored = 0`.
  4. 아니면 후보마다 `west = waiting + max(0, used_i − used_snap)`, `q = min(1, west / limit)`, `kv` 를 [0, 1] 로 자르고 `score = a·free/limit + b·(1 − q) + c·(1 − kv)`. `score > best + 1e-9` 일 때만 바꿔 동점은 설정 순서. `scored = 1`.
  5. 고른 후보에 `ZADD` · `PEXPIRE`(지금과 같음).
- **Go:** 새 메서드 `Pick(ctx, cands) (Picked{Name, Token, Scored}, ok, err)` 를 만들고 기존 `Acquire` 는 그것을 감싸 시그니처를 유지한다(호출부 · 테스트 변경 최소). `slots.New` 에 모드 · 가중치를 넘기는 옵션. 내부 `key()` 는 `SlotKey` 를 쓴다. `HasCapacity` · `Renew` 는 바꾸지 않는다.
- **워커:** `ROUTING_MODE`(`slots` 기본 | `score`), `SCORE_WEIGHTS`(기본 `"1,1,1"`, 셋 다 유한 · ≥ 0 · 합 > 0, 아니면 시작 실패). 지표 `llmgw_worker_picks_total{backend,by=score|slots}`. 회로 · 시도한 후보 빼기 · 폴백 흐름은 바꾸지 않는다.
- **검증:**
  1. `TEST_REDIS_ADDR=localhost:16379 go test -race -count=3 ./internal/slots/... ./internal/worker/...` 통과, SKIP 0. 기존 `slots_test` · 워커 테스트가 그대로 통과.
  2. 새 표 주도 테스트(실제 Redis): 지표 없음 → 지금과 같은 선택 · scored 0 / 계층의 일부만 지표 → 대체 / 모두 지표 → 점수 최대 · scored 1 / `mode=slots` 는 지표 무시 / `free 0` 후보는 점수가 높아도 제외(그 후보의 지표 없음은 판단에서 뺀다) / 상위 계층 가득 → 다음 계층에서 점수 / 후보 1개 / 대기 모두 0 / `kv` 만 없음 · `kv=nan` · `waiting=-1` · `kv=1.7`(자름) · `at` 낡음 · 필드가 숫자 아님 / 동점(실수 오차) → 설정 순서 / 가중치 한 항만 0 / **보낸 만큼 보정**: 같은 스냅샷에서 연달아 Pick 하면 고른 백엔드의 점수가 내려가 번갈아 간다(R4 의 예 1 을 그대로 재현해 연속 길이 ≤ 2).
  3. 워커 설정 테스트: `SCORE_WEIGHTS` 의 `0,0,0` · 음수 · `NaN` · 개수 틀림 거부, `ROUTING_MODE` 이상값 거부.
  4. `go vet ./...` · `gofmt -l .` 빈 출력.
- **범위 밖:** 수집기 · 모의 서버 · 배포 · 문서 · e2e(T25).

### T24 배포 · 이미지 · 부하 (`Dockerfile`, CI, `deploy/`, `scripts/loadtest.sh`, `deploy/loadtest/k6`) — ADR-060 · 061 · 064 · 065 · 067 · 068
- **목표:** 수집기를 이미지에 넣고, 컴포넌트와 비교 구성 두 개, k6 `MIX`, 스크랩 설정을 만든다.
- **대상 파일:** 고칠 것 `Dockerfile`(`./cmd/collector` 추가), `.github/workflows/ci.yml`(필요하면), `deploy/monitoring/config/prometheus.yml`(스크랩 대상에 `collector`), `deploy/overlays/vllm/*`(컴포넌트 · `metrics_interval: "5s"` · `ROUTING_MODE=score`), `deploy/loadtest/k6/scenarios.js`, `scripts/loadtest.sh`(구성 이름 허용, `MIX` 길이). 만들 것 `deploy/components/collector/`, `deploy/overlays/load-score/`, `deploy/overlays/load-score-slots/`. 건드리지 말 것 `internal/`, `cmd/` 의 Go 코드, `docs/`.
- **컴포넌트 `collector`:** Deployment 1개(`strategy: Recreate`, 같은 이미지 `command: ["/collector"]`, 포트 이름 `metrics` 8001, requests cpu 20m · mem 32Mi, limits cpu 200m · mem 64Mi, 기존 파드와 같은 securityContext), BACKENDS 는 워커와 같은 ConfigMap, vllm 구성에서는 같은 Secret 의 `VLLM_URL` · `VLLM_MODEL` 을 `secretKeyRef` 로(모델 값은 쓰지 않지만 파서가 요구).
- **`load-score`:** `load` 를 바탕으로 — 모의 3대 모두 **계층 1**, 슬롯 한도 각 16, `MOCK_QUEUE_MAX` 16(셋 다), `mock-c` 만 `MOCK_MAX_CONCURRENCY` 2 · `MOCK_KV_CAPACITY_TOKENS` 1024(a · b 는 16 · 4096), 워커 **4개 고정**(KEDA 없음, `WORKER_CONCURRENCY` 4), 수집기 컴포넌트, `ROUTING_MODE=score`. **`load-score-slots`:** `load-score` + `ROUTING_MODE=slots` 만 다름.
- **값의 근거(메인 계산, V5 가 확인):** 모의 지연(§15.3) 기준 짧은 요청(32 토큰) ≈ 0.72s, 긴 요청(512) ≈ 5.5s, 70 : 30 이면 평균 ≈ 2.15s. 도착 4 rps → 평균 동시 ≈ 8.6, 워커 동시 상한 16 → 가동률 ≈ 0.54(워커 앞 큐가 밀리지 않음). 지금 방식은 진행 수를 고르게(셋 각 ≈ 3) 맞추려 하므로 처리 2 인 `mock-c` 에 대기열이 생긴다 → 대기 수 신호. 대기열 16 · 처리 2 의 최악 대기 ≈ 16 × 2.15 / 2 ≈ 17s < 첫 조각 30s(ADR-042).
- **k6 `MIX`:** 스트림, `constant-arrival-rate` 4 rps 300초(앞 30초는 판정에서 뺌), 요청 i 는 `i % 10 < 3` 이면 긴 요청(`max_tokens` 512) 아니면 짧은 요청(32), 프롬프트 고정. 요약에 짧은 · 긴 요청별 TTFT 를 나눠 남긴다.
- **`loadtest.sh`:** 구성 `load-score` · `load-score-slots` 허용, `MIX` 길이 300.
- **검증:**
  1. `docker build .` 성공, 이미지에 `/collector` 가 있다(`docker run --rm --entrypoint /collector … ` 이 설정 오류로 즉시 끝나는 것으로 확인 — 값 출력 없이 종료 코드만).
  2. `kubectl kustomize deploy/overlays/{load-score,load-score-slots,vllm,local,load,load-keda,gitops}` 모두 성공. `load-score` 와 `load-score-slots` 의 차이가 `ROUTING_MODE` 한 줄뿐(`diff` 출력). local · load · load-keda · gitops 의 출력이 이 태스크 전과 **같다**(수집기가 끼지 않음, `diff` 로).
  3. `bash -n scripts/loadtest.sh`, `scripts/loadtest.sh load-score FOO` 가 usage 로 끝남.
  4. k6 스크립트 문법: `k6 inspect` 또는 `node --check` 중 가능한 것.
- **범위 밖:** 클러스터에서 돌리기(V5), 문서(T25), Go 코드.

### T25 끝-끝 테스트 · architecture 갱신 (`internal/e2e`, `docs/architecture.md`) — T21 ~ T23 뒤
- **목표:** 모의 서버 + 수집기 + 워커가 함께 점수로 고르는 것과, 수집기가 멈추면 지금 방식으로 돌아가는 것을 e2e 로 보이고, 문서를 최신으로.
- **대상 파일:** `internal/e2e/*`, `docs/architecture.md`. 건드리지 말 것 그 밖 전부.
- **e2e:** (1) 모의 2대 같은 계층, 하나만 처리 1 · 대기열 있음, `ROUTING_MODE=score` 로 요청 N 개를 보내 대기열 쪽 비중이 slots 모드보다 낮다(같은 시드 · 같은 요청). (2) 수집기를 멈추면 `max_age` 뒤 `picks_total{by=slots}` 가 오른다. (3) `ROUTING_MODE` 기본(slots)은 지표가 있어도 `by=slots` 만. 시간은 짧은 주기(예 100ms)와 채널로, `time.Sleep` 으로 기다리지 않는다(필요하면 폴링 + 마감).
- **architecture:** T21 ~ T24 보고의 "적을 것"을 반영 — §1 구성요소(수집기), §5 슬롯(점수 · 대체 · 보정), §7 모의 서버(대기열 · vLLM 지표, `llmgw_` 예외), §8 설정 표(`ROUTING_MODE` · `SCORE_WEIGHTS` · `COLLECT_*` · `metrics_interval` · `MOCK_QUEUE_MAX` · `MOCK_KV_CAPACITY_TOKENS`), §9 지표, §11 포트(수집기 파드 안 8001), §12 바이너리, §14 한계(모의 지표는 게이트웨이가 보낸 요청의 함수라 진짜 vLLM 의 독립 정보와 다름 · 진짜 vLLM 은 읽힘만 확인 · 각 1번 측정), 새 §15.8 자리(V5 숫자는 메인이 채움).
- **검증:** `TEST_REDIS_ADDR=localhost:16379 go test -race -count=3 -v ./internal/e2e/...` 통과 · SKIP 0. architecture 의 환경변수 기본값이 `cmd/*/main.go` 와 같다(대조 목록).
- **범위 밖:** 다른 코드 · 매니페스트.

### V5 비교 측정 (클러스터, 모의 백엔드만) — ADR-064
- **판정 기준(돌리기 전에 고정):** 30초 이후 구간에서
  - **효과 있음:** 점수 방식의 `mock-c` 비중이 지금 방식보다 **5%p 이상** 낮고, 워커 TTFT(`llmgw_worker_stream_ttft_seconds`, 전체) **평균**이 **15% 이상** 낮다.
  - **차이를 확인하지 못함:** 둘 중 하나라도 30초 구간별 퍼짐(최대 − 최소) 안에 들어간다.
  - 그 밖은 "작은 개선(1회라 불확실)".
  - 함께 적는 값: 워커 TTFT p50 · p95(백엔드별), 짧은 · 긴 요청별 k6 TTFT, 게이트웨이 TTFT(참고), 429 · `fallbacks_total` · `backend_requests{result=busy}`, `vllm:num_requests_waiting{mock-c}` 최대, `picks_total{by}`, 같은 백엔드로 연속 간 최대 길이(가능하면), 노드 CPU 최대.
- **선행 확인:** 지금 방식 런 중 `mock-c` 의 `vllm:num_requests_waiting > 0` 인 순간이 있어야 한다. 없으면 측정 무효 — 멈추고 보고(값 조정은 메인이 결정).
- **순서:** `scripts/monitoring.sh up` → `loadtest.sh load-score-slots MIX` → `loadtest.sh load-score MIX` → 숫자 → 앱 · 모니터링 내림(KEDA 는 둠). 진짜 vLLM 쓰지 않음.

### 메인 — 진짜 vLLM 지표 읽힘 확인 (ADR-058 · 066)
`deploy-local.sh vllm` 뒤 채팅 요청 없이: 수집기 `/metrics` 의 `llmgw_collector_scrapes_total{backend="vllm",result="ok"}` 가 5초마다 오르고, Redis `HGETALL llmgw:load:vllm` 에 다섯 필드(값은 길이 · 형식만 보고), `PTTL` ≤ 15000. 끝나면 앱을 내린다.

## 운영 전환 — 모델 서버 PC 의 WSL k3s 와 weather-chat 연결 (설계 architecture §17, ADR-069 ~ 086, 리뷰 `docs/sessions/R5.md`)

**순서:** T26 · T27 병렬(파일 안 겹침) → 메인 재검증 · 커밋 → T28 → 메인 재검증 · 커밋 → 푸시(사용자 승인) → **V6**(모델 서버 PC 의 세션) → weather-chat 연결(그 저장소의 세션: 플래그 · 마감 헤더) → **V7**(연결 뒤 숫자). 요청 우선순위 · 스크립트 이전은 범위 밖(ADR-081).

**공통 규칙:** CLAUDE.md 를 따른다. 테스트는 `TEST_REDIS_ADDR=localhost:16379`(`scripts/test-redis.sh up`)로 SKIP 0 을 확인한다. Mac 의 기존 구성(local · vllm · load*)의 동작은 바꾸지 않는다(V3 ~ V5 재현성). 비밀값(vLLM 주소 · 서빙 이름)은 출력 · 로그 · 문서 · 테스트에 남기지 않는다. weather-chat 저장소는 읽기만 한다.

### T26 게이트웨이: 지표 전용 포트 · 마감 헤더 (ADR-079 · 081)
- **목표:** 게이트웨이 `/metrics` 를 API 와 다른 리스너로 옮기고, 클라이언트 마감 헤더를 작업 마감에 반영한다.
- **고칠 것:** `internal/gateway/`(+ 테스트), `cmd/gateway/main.go`, `deploy/base/gateway.yaml`(컨테이너 포트 `metrics` 8002 추가), `deploy/monitoring/config/prometheus.yml`(스크랩 대상 정리), `docs/architecture.md`(게이트웨이 설정 표 · §11 포트 · §15 스크랩 문장).
- **건드리지 말 것:** `deploy/base/kustomization.yaml` · `mock.yaml` · `deploy/overlays/**` · `deploy/components/**`(T27), 워커 · 수집기 코드.
- **동작:**
  1. 새 env `METRICS_ADDR`(기본 `:8002`). `/metrics` 는 이 리스너에서만 답하고 API 리스너(`LISTEN_ADDR`)의 `/metrics` 는 404. 두 리스너는 같은 종료 순서(§10)를 따르되 지표 리스너는 API 가 다 닫힌 뒤 닫는다. 시작할 때 두 주소가 같으면 설정 오류로 바로 끝낸다.
  2. 헤더 `X-Request-Timeout-Ms`(정수 밀리초): 1 이상이면 실효 제한 = `min(REQUEST_TIMEOUT, 헤더)` 로 요청 ctx 와 작업 `DeadlineMS` 를 모두 잡는다. 없거나 정수가 아니거나 ≤ 0 이면 무시하고 `REQUEST_TIMEOUT`. 취소 키 TTL 은 그대로. 스트림 요청도 같은 규칙(스트림 최대 길이는 따로).
  3. 지표: 헤더로 줄어든 요청 수 `llmgw_gateway_client_deadline_total{applied="yes|ignored"}`(헤더가 있을 때만 셈, 라벨 두 값).
- **Prometheus:** gateway 는 `metrics` 포트만, mock 은 `http`, worker · collector 는 `metrics` 를 긁게 relabel 을 고친다(gateway 의 `http` 를 긁어 404 대상이 생기지 않게).
- **검증:**
  - `gofmt -l .` 빈 출력, `go vet ./...` 통과.
  - `go test -race ./internal/gateway/... ./internal/e2e/...` 통과 · SKIP 0. 표 주도 테스트로 다음을 고정한다: API 리스너 `/metrics` 404 · 지표 리스너 200, 헤더 없음 / `3000` / `0` / `-5` / `abc` / `999999`(→ 60s 로 고정) 각각의 `DeadlineMS`, 주소 중복 시 설정 오류. 헤더가 짧은 요청이 그 시간 뒤 504(주입한 시계, `time.Sleep` 없음).
  - `scripts/deploy-local.sh local` → `kubectl --context orbstack -n llm-gateway port-forward deploy/gateway 18802:8002` 의 `/metrics` 200 · `localhost:18000/metrics` 404 · chat 200. `scripts/monitoring.sh up` 뒤 Prometheus `up{job="llm-gateway"}` 가 모두 1(내려간 대상 0). 끝나면 모두 내린다.
- **범위 밖:** 운영 오버레이 · Service(T28), 상관 키 · 클라이언트 라벨(뒤로 미룸).

### T27 모의 서버를 컴포넌트로 (ADR-083)
- **목표:** `deploy/base/mock.yaml` 을 `deploy/components/mock-backends/` 로 옮기고, 모의 서버를 쓰는 오버레이가 이 컴포넌트를 붙인다. **렌더 결과는 바뀌지 않는다.**
- **고칠 것:** `deploy/base/kustomization.yaml`, `deploy/base/mock.yaml`(이동), `deploy/components/mock-backends/`(새로), `deploy/overlays/{local,vllm,load,load-fixed12,load-hpa,load-keda,load-score,load-score-slots}/kustomization.yaml` 중 필요한 것(대개 `local` 하나 — 나머지가 `local` 을 상속하면 그대로). `docs/architecture.md` 는 고치지 않는다(T26 과 겹침) — §10 트리 · 설명에 바꿀 문장을 보고에 적으면 메인이 반영한다.
- **건드리지 말 것:** `deploy/base/gateway.yaml`(T26), `deploy/overlays/gitops`(T28 — 이번엔 `../local` 상속 그대로라 렌더 동일), 코드.
- **검증:** 바꾸기 전 `kubectl kustomize deploy/overlays/<o>` 출력을 스크래치에 저장하고, 바꾼 뒤 9개(위 8개 + gitops) 모두 `diff` 가 비어 있다. `kubectl kustomize deploy/base` 에 mock 이 없다. `bash -n scripts/*.sh`.
- **범위 밖:** 모의 서버 설정 변경.

### T28 운영 오버레이 · 스크립트 · 설치 절차 (ADR-075 ~ 077 · 079 · 081 ~ 086) — T26 · T27 커밋 뒤
- **목표:** `deploy/overlays/gitops` 를 운영 구성으로 바꾸고, 운영 PC 에서 쓸 스크립트와 절차를 만든다.
- **고칠 것:** `deploy/overlays/gitops/`(kustomization · `backends.json` 새로), `deploy/base/redis.yaml`(`strategy: Recreate`, 이미지 태그를 지금 쓰는 7.x 의 정확한 버전으로 고정), `deploy/addons/argocd/kustomization.yaml`(`argocd-applicationset-controller` replicas 0), `scripts/prod.sh`(새로), `scripts/argocd.sh`(컨텍스트를 인자/환경변수로, 기본 `orbstack` 유지), `docs/architecture.md` §17(설치 절차 · 포트) · §11 · §16 필요한 곳.
- **운영 구성(gitops):** `../../base` 위에 —
  - `worker-backends`: vLLM 하나(`url_env` VLLM_URL · `model_env` VLLM_MODEL, tier 1, `max_concurrency` 8, `metrics_interval` 없음).
  - gateway: replicas 1, `MODEL_NAME` ← Secret `llm-gateway-vllm` 키 `VLLM_MODEL`, `MAX_QUEUE` 16.
  - worker: replicas 1, `WORKER_CONCURRENCY` 8, Secret 의 `VLLM_URL` · `VLLM_MODEL`, `ATTEMPT_TIMEOUT` **7s 임시값**(주석 `TODO(verify)`: V6 에서 weather-chat 의 vLLM 호출 p99 를 보고 메인이 고정, ADR-082). `ROUTING_MODE` 는 넣지 않는다(기본 slots).
  - Service: `gateway`(18000, base 그대로), `gateway-metrics` LoadBalancer 18002 → 8002, `worker-metrics` LoadBalancer 18003 → 8001. §11 포트 표에 "모델 서버 PC" 행으로 추가.
  - 이미지: `images:` 항목은 `llm-gateway` 하나만(`newTag` 줄 정확히 하나 — CI bump 가정, ADR-084).
  - 수집기 · KEDA · 모의 서버 없음.
- **`scripts/prod.sh`:** `secret` — `.env` 의 `VLLM_URL` · `VLLM_MODEL` 로 네임스페이스(없으면 생성)와 Secret 을 만든다(값 출력 · 명령줄 인자 금지, `deploy-local.sh` 방식). `restart` — gateway · worker `rollout restart`. `check` — 파드 · Service · Argo 상태 요약(값 출력 없음). `reach` — 일회용 파드(`curlimages/curl` 버전 고정, 끝나면 삭제)로 Secret 의 주소 `/v1/models` HTTP 코드만 출력(ADR-080 첫 검증). 컨텍스트는 env `KCTX`(기본 `default` — k3s 의 기본 이름). **네임스페이스를 지우는 명령은 넣지 않는다**(ADR-085).
- **설치 절차(§17 에 글로):** k3s 설치 명령(`--disable traefik,metrics-server,local-storage --disable-helm-controller`, 버전 고정) · kubeconfig 권한 · `prod.sh secret` → `prod.sh reach` → `argocd.sh up`(컨텍스트 지정) → `prod.sh check`. `.wslconfig` 메모리 확인 · 20GB 기준(ADR-086).
- **검증 (Mac):**
  - `kubectl kustomize deploy/overlays/gitops`: Deployment 는 gateway · worker · redis 뿐(모의 · 수집기 없음), 이미지 `ghcr.io/...` 하나 · `newTag` 줄 1개, Service 3개 포트 18000 · 18002 · 18003, gateway env 에 `MODEL_NAME` secretKeyRef. `kubectl --context orbstack apply --dry-run=server -k deploy/overlays/gitops` 통과(네임스페이스 먼저).
  - 다른 8개 오버레이 렌더는 T27 기준선과 비교해 **redis 의 strategy · 이미지 태그만** 다르다.
  - 끝-끝(임시, 커밋하지 않음): 스크래치 디렉터리에 gitops 를 상속하고 이미지만 `llm-gateway:dev` 로 바꾼 오버레이 + 같은 네임스페이스의 임시 모의 서버(`fake-vllm`, mockllm 이미지)를 만든다. 가짜 값으로 Secret 을 만들어(`VLLM_URL=http://fake-vllm:8000`, `VLLM_MODEL=fake-served`) 배포한 뒤: `model: "fake-served"` + `response_format` 이 든 chat 200, `model: "llmgw-default"` 는 404, 헤더 `X-Request-Timeout-Ms: 3000` 이 붙은 요청의 동작, `localhost:18002/metrics` · `localhost:18003/metrics` 200, `bash scripts/prod.sh check` 동작(KCTX=orbstack). 끝나면 네임스페이스를 지운다(Mac 이라 괜찮음).
  - `bash -n scripts/*.sh`, `go test` 는 코드 변경이 없으면 생략.
- **범위 밖:** 실제 k3s 설치 · 운영 배포(V6), weather-chat 변경.

### V6 운영 PC 에서 올리기와 확인 (모델 서버 PC 의 WSL 에서 도는 세션) — 푸시 뒤
- 사용자가 모델 서버 PC 의 WSL 에 이 저장소를 받고 새 세션을 연다. 순서는 §17 설치 절차.
- **보고할 숫자:** ① `prod.sh reach` 코드(200 이 아니면 멈추고 보고 → ADR-080 대안은 메인이 명세) ② Argo `Synced/Healthy` · 파드 수 ③ 게이트웨이 경유 `response_format` 요청 1건 200, `requests_total{code="404"}` 0 ④ weather-chat Prometheus 컨테이너에서 18002 · 18003 긁힘 ⑤ k3s · Argo · 앱을 올린 뒤 WSL `free -h`, 재부팅 직후 vLLM 로딩 중 `used` 최고값 ⑥ weather-chat 에 쌓인 vLLM 호출 시간 p50 · p95 · p99(→ ADR-082 값).
- 진짜 vLLM 에는 확인용 요청 몇 건만(ADR-018).

### V7 연결 뒤 (weather-chat 이 플래그 · 마감 헤더를 켠 뒤)
- 8초 포기 → `cancelled_total` 증가와 vLLM `num_requests_running` 감소 시간, 연결 전 · 후 제보 처리 시간 비교, 하루 동안 코드별 요청 수(502 · 504 · 429 · 404 · 499). 숫자를 architecture §17 과 progress 에 적는다.
