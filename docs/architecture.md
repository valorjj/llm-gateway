# 아키텍처 (1단계)

> 1단계 범위: 게이트웨이 + 워커 + 모의 백엔드를 OrbStack 내장 k8s 에 배포한다. 오토스케일(KEDA)은 2단계, 진짜 vLLM 연결·자동 배포(Argo CD)는 3단계라 여기서는 **자리만** 표시한다. 근거는 괄호 안 ADR 번호. R1 설계 리뷰(2026-12-16)를 반영했다. 여유 주간에 SSE 스트리밍(ADR-035 ~ 052, T16 ~ T20)을 더했고, 해당 절에 반영했다(§2.0 · §3.6 · §4.1). 이어서 vLLM 지표 기반 분배(ADR-053 ~ 068, T21 ~ T25)를 더했고 §1 · §5 · §7 · §8 · §9 · §11 · §12 · §14 · §15.8 에 반영했다.

## 1. 구성요소

```mermaid
flowchart LR
  C[클라이언트<br/>OpenAI SDK · k6] -->|POST /v1/chat/completions| G
  subgraph k8s["k8s 네임스페이스 llm-gateway (OrbStack 단일 노드)"]
    G[gateway ×2<br/>수용 제어 · 큐 넣기 · 응답 대기]
    R[(Redis<br/>Stream 큐 · 슬롯 · 회로 차단 · 응답 List)]
    W[worker ×2, 파드당 동시 4<br/>2단계: KEDA 가 1~12개로 조절]
    M1[mock-a 슬롯 16<br/>계층 1]
    M2[mock-b 슬롯 16<br/>계층 2]
    M3[mock-c 슬롯 16<br/>계층 2]
    COL[collector ×1<br/>백엔드 지표 → Redis]
    G <--> R
    W <--> R
    W --> M1 & M2 & M3
    COL -.GET /metrics.-> M1 & M2 & M3
    COL --> R
  end
  W -.3단계.-> V[진짜 vLLM<br/>모델 서버 PC]
```

| 구성요소 | 바이너리 | 하는 일 | 상태 |
| --- | --- | --- | --- |
| gateway | `cmd/gateway` | OpenAI 호환 HTTP 입구. 요청 검증 → 수용 제어(대기 한도) → 큐에 넣기 → 자기 파드 응답 List 에서 응답을 받아 돌려준다. `stream: true` 면 조각을 SSE 로 흘려보내고, 응답을 못 받고 나가면 취소 키를 남긴다 | 상태 없음 (진행 중 요청만 메모리) |
| worker | `cmd/worker` | 백엔드에 여유가 있을 때만 큐에서 작업을 꺼내, 가장 좋은 계층의 슬롯을 얻어 호출한다. 실패하면 다른 백엔드로 폴백, 결과를 응답 List 에 넣는다. 스트림 작업은 조각마다 넣고, 취소 키를 감시한다 | 상태 없음 |
| mockllm | `cmd/mockllm` | vLLM(OpenAI 호환) 흉내. 지연·동시 한도·실패율을 설정·주입할 수 있고, SSE 스트림으로도 답한다 | 메모리 |
| collector | `cmd/collector` | 백엔드마다 `/metrics` 를 주기적으로 읽어 대기 수(`vllm:num_requests_waiting` 합) · KV 사용률(`vllm:kv_cache_usage_perc` 최댓값)을 Redis 해시 `llmgw:load:{backend}` 에 쓴다(§5.1). 워커가 `ROUTING_MODE=score` 일 때만 쓰며, 수집기가 없거나 멈춰도 워커는 슬롯 방식으로 돌아간다. 백엔드 URL · 서빙 이름은 로그 · 지표에 남기지 않고 이름만 쓴다 | 상태 없음 (Deployment 1개, `Recreate`) |
| Redis | 공식 이미지 | 큐·슬롯·회로 차단·응답의 유일한 공유 상태. 영속성 없음 (ADR-010) | — |

네 바이너리는 이미지 하나에 담고 Deployment 의 `command` 로 고른다 (ADR-015).

### 1.1 용량 관계 (ADR-016)

- **천장 = 백엔드 슬롯 총합** (1단계 48). 워커가 아무리 많아도 동시에 백엔드로 나가는 요청은 이 수를 넘지 않는다 (ADR-008).
- **처리량 = 워커 파드 수 × `WORKER_CONCURRENCY`(4)** 가 천장보다 작은 동안은 워커 수에 비례한다. 그래서 2단계에서 KEDA 로 워커를 늘리면 처리량이 오른다.
- **KEDA 최대 파드 수 = 슬롯 총합 ÷ `WORKER_CONCURRENCY`** (= 12). 그 너머는 늘려도 천장에 막히므로 늘리지 않고, 큐가 `MAX_QUEUE` 에 닿으면 429 로 거절한다.
- 이 관계 덕분에 워커 고루틴 총수 ≤ 슬롯 총합이 유지되어, §3 의 "여유가 있을 때만 읽기"가 대기 요청을 `lag` 에 정확히 남긴다.

## 2. 요청 흐름

```mermaid
sequenceDiagram
  autonumber
  participant C as 클라이언트
  participant G as gateway (파드 g1)
  participant R as Redis
  participant W as worker 고루틴
  participant B as 백엔드(mock / vLLM)
  C->>G: POST /v1/chat/completions
  G->>G: 검증 (JSON · model · 크기), 작업 id 생성
  G->>R: XLEN · XINFO GROUPS → 대기 = XLEN − pending
  alt 대기 ≥ MAX_QUEUE
    G-->>C: 429 + Retry-After
  end
  G->>G: 대기자 등록(id) — XADD 보다 먼저
  G->>R: XADD llmgw:jobs {id, v=2, stream, reply_to=g1, deadline, body}
  W->>R: slots.hasCapacity (Lua, 예약 안 함)
  W->>R: XREADGROUP COUNT 1 BLOCK 1s
  Note over W: 하트비트 시작 (읽은 때부터 Done 까지)
  W->>R: slots.acquire (Lua) → 가장 좋은 계층의 백엔드 b
  W->>B: POST /v1/chat/completions (시도 타임아웃)
  alt 성공 또는 4xx(429 제외)
    B-->>W: 응답
  else 재시도할 실패 (연결 · 5xx · 429 · 타임아웃)
    W->>R: breaker.fail(b) (429 는 제외) · slots.release(b)
    W->>R: slots.acquire (시도한 것·열린 것 제외) → b2
    W->>B: 재시도 (MAX_ATTEMPTS 까지, 마감 안에서만)
  end
  W->>R: RPUSH replies:g1 {id, status, body, backend, attempts} + EXPIRE
  W->>R: XACK + XDEL · slots.release
  G->>R: (파드당 1개 루프) BLPOP replies:g1
  G->>G: id 로 대기자 채널 찾기
  G-->>C: 200 (+ X-Request-Id · X-LLMGW-Backend · X-LLMGW-Attempts)
```

### 2.0 스트리밍 요청 (`stream: true`, ADR-035 ~ 052)

위 흐름에서 백엔드 호출과 응답 전달 부분만 다르다. 나머지(수용 제어 · 큐 · 슬롯 · 폴백)는 같다.

```mermaid
sequenceDiagram
  autonumber
  participant C as 클라이언트
  participant G as gateway
  participant R as Redis
  participant W as worker 고루틴
  participant B as 백엔드
  C->>G: POST (stream: true)
  G->>G: RegisterStream(id, 256) · XADD {v=2, stream=1}
  W->>R: 취소 키 한 번 확인 · (재전달이면 마커 확인, §3.6)
  W->>B: ChatStream (첫 조각까지만 폴백)
  B-->>W: data 조각 …
  W->>R: RPUSH replies:g1 {kind=chunk, seq=0, epoch, backend, attempts} + SET stream:{id}
  G-->>C: 200 text/event-stream + 첫 data 줄 (Flush)
  loop 조각마다
    B-->>W: data 조각
    W->>R: RPUSH {chunk, seq=n, epoch}
    G-->>C: data 줄 (Flush)
  end
  B-->>W: [DONE]
  W->>R: RPUSH {kind=end, seq=마지막+1}
  G-->>C: data: [DONE]
  Note over C,G: 클라이언트가 중간에 끊으면 G 가 SET cancel:{id}, 워커 감시 고루틴이 보고 백엔드 요청을 끊는다
```

- **첫 조각 전 실패**는 비스트리밍과 같다: 전체 응답(`kind` 없음)으로 상태 코드 + JSON 오류가 간다. 스트림 요청이어도 이 구간에서는 JSON 으로 답한다(ADR-046).
- **첫 조각 뒤 실패**는 `abort` 메시지다. 게이트웨이는 오류 줄 한 줄을 쓰고 `[DONE]` 없이 닫는다(ADR-052).

### 2.1 클라이언트가 보는 응답 (ADR-005, 006)

| 상황 | 상태 코드 | 본문 `error.type` |
| --- | --- | --- |
| 성공 | 200 | 백엔드 본문. `model` 만 `MODEL_NAME` 으로 바꾼다(200 JSON 본문에만) |
| 성공(스트림) | 200 · `Content-Type: text/event-stream` · `Cache-Control: no-cache` · `X-LLMGW-Backend` · `X-LLMGW-Attempts` | SSE `data:` 줄들 + `data: [DONE]`. 조각마다 `model` 을 바꾼다(`openai.RewriteModel`). 헤더는 첫 조각을 받은 뒤에 확정된다 |
| JSON 오류 · 필수 필드 없음 | 400 | `invalid_request_error` |
| `model` 이 `MODEL_NAME` 이 아님 | 404 | `model_not_found` |
| 본문이 `MAX_BODY_BYTES` 초과 | 413 | `invalid_request_error` |
| 대기 한도 초과 (수용 제어) | 429 + `Retry-After: 1` | `queue_full` |
| 백엔드가 4xx(429 제외) | 백엔드 코드 그대로 | 백엔드 본문 그대로 |
| 모든 시도 실패 · 쓸 백엔드 없음 · 독이 든 메시지 | 502 | `upstream_unavailable` |
| 작업 본문이 JSON 객체가 아님(워커가 판단) | 400 | `invalid_request_error` |
| 워커 응답이 4xx/5xx 인데 본문이 비어 있음 | 그 코드 그대로 | 4xx `invalid_request_error` · 5xx `upstream_unavailable` (게이트웨이가 만듦) |
| 마감(`REQUEST_TIMEOUT`) 초과 | 504 | `timeout` |
| Redis 명령 실패 | 503 | `service_unavailable` |

오류 본문은 OpenAI 형식 `{"error":{"message","type","code"}}` 이다.

**스트림이 시작된 뒤(이미 200)** 의 실패는 상태 코드를 바꿀 수 없으므로 SSE 오류 줄 한 줄로 알린 뒤 `[DONE]` 없이 연결을 닫는다. `{"error":{"message":"…","type":"upstream_error","code":"…"}}`:

| 상황 | `code` | `streams_total{result}` |
| --- | --- | --- |
| 워커가 `abort` 를 보냄(백엔드 끊김 · 무소식 · 워커 죽음 뒤 회수) | 워커가 정한 값 | `upstream_error` |
| 순번 누락(`Seq` 가 건너뜀) | `stream_interrupted` | `upstream_error` |
| 분배기 채널이 넘침(클라이언트가 너무 느림) | `stream_interrupted` | `overflow` |
| 조각 사이 `STREAM_IDLE_TIMEOUT` 초과 | `stream_idle_timeout` | `idle_timeout` |
| 전체 `STREAM_MAX_DURATION + 5s` 초과 | `stream_timeout` | `timeout` |
| 클라이언트가 끊음 · 쓰기 오류 | (쓸 곳이 없음) | `client_cancel` |

`llmgw_gateway_requests_total{code}` 는 스트림이면 **헤더를 확정할 때 200 으로 굳는다.** 중간 실패는 `streams_total{result}` 로 본다.

### 2.2 요청 id

- **작업 id 는 게이트웨이가 만든다**(16바이트 난수 hex). 대기자 map 의 키이자 큐·응답의 키다.
- 클라이언트가 보낸 `X-Request-Id` 는 로그와 응답 헤더 에코로만 쓴다(없으면 작업 id 를 쓴다). 남이 같은 값을 보내도 응답이 섞이지 않는다.

## 3. 큐와 워커 루프 (ADR-003, 007, 008)

### 3.1 키와 필드

- Stream `llmgw:jobs`, 소비자 그룹 `workers`(키 접두사는 Stream 에만 붙는다). 그룹은 `XGROUP CREATE llmgw:jobs workers 0 MKSTREAM`(이미 있으면 `BUSYGROUP` 무시). 시작 ID 를 `0` 으로 해 그룹보다 먼저 들어온 작업도 읽는다.
- 소비자 이름 `{POD_NAME}-{고루틴 번호}`, 회수 담당은 `{POD_NAME}-reclaim`.
- 작업 필드: `id`, `reply_to`(게이트웨이 파드), `deadline_ms`, `enqueued_ms`, `body`(원 요청 JSON), `v`(작업 형식 버전, 없으면 1, 지금은 `queue.JobVersion` = 2), `stream`(`"1"` 이면 스트리밍). 게이트웨이는 항상 `v=2` 로 넣는다(ADR-049). 읽는 쪽은 높은 버전도 정상 디코딩해 돌려주고 판단은 워커가 한다.

### 3.2 처리 고루틴 한 바퀴 (`WORKER_CONCURRENCY` 개가 돈다)

1. **여유 확인 (예약하지 않음):** 후보 = 전체 − 회로 열린 백엔드. Lua `hasCapacity` 로 후보 중 빈 슬롯이 하나라도 있는지 본다. 없으면 백오프(50ms→200ms, 지터) 후 1로. **후보가 0개(모든 회로가 열림)면 기다릴 이유가 없으므로 바로 읽어서 5에서 즉시 502** 로 끝낸다.
2. **읽기:** `XREADGROUP … COUNT 1 BLOCK 1000`. 없으면 1로.
   **높은 버전 작업:** 읽은 작업의 `v` 가 `queue.JobVersion` 보다 크면 처리하지 않고 하트비트도 돌리지 않은 채 돌아간다(PEL 에 남아 새 버전 워커가 회수, `jobs_total{outcome="unsupported_version"}`, ADR-049).
3. **하트비트 시작:** 별도 고루틴이 `HEARTBEAT_INTERVAL` 마다 Lua `heartbeat` 를 부른다 — `XPENDING` 으로 이 항목의 소유자가 **아직 나인지** 확인하고, 나일 때만 `XCLAIM … 0 id JUSTID` 로 idle 을 0 으로 되돌린다. 소유자가 바뀌었으면(다른 워커가 회수) 작업 ctx 를 취소하고 **응답·ACK 없이 손을 뗀다.** 하트비트는 읽은 때부터 `Done` 까지 돈다(슬롯을 기다리는 백오프 구간 포함). 쥐고 있는 슬롯이 있으면 같은 박자로 `slots.Renew` 도 한다(§5). 작업마다 감시 고루틴이 `CANCEL_POLL_INTERVAL` 마다 취소 키(§3.6)를 확인한다.
4. **마감 확인:** `deadline_ms` 가 지났으면 호출하지 않고 `Done`, `outcome="expired"`. (게이트웨이는 이미 504 를 줬다.) 슬롯이 필요 없어서 포화 중에도 만료 작업은 여유가 생기는 대로 빠르게 치워진다.
5. **시도 루프 (§5, §6):** 후보 = 전체 − 열린 것 − 이번 요청에서 시도한 것. **후보가 비었으면 바로 502.** 후보가 있는데 슬롯이 없으면 마감 안에서 백오프로 기다린다(마감이 지나면 4 와 같이 버린다).
6. **마무리:** 응답 `Push`(스트림이면 조각을 이미 넣었고 `end` · `abort`) → `Done`(`XACK` + `XDEL`) → 슬롯 `Release` → 하트비트 중지.

"여유가 있을 때만 읽기"라서, 백엔드가 모두 차 있으면 작업은 읽히지 않고 스트림에 대기로 남는다. 대기 수(§3.3)는 수용 제어의 신호, 스트림 길이(대기 + 처리 중)는 2단계 KEDA 의 신호다(ADR-029).

**경쟁 (T5 에서 확인):** 여유 확인을 통과해 이미 `XREADGROUP BLOCK` 에 들어간 고루틴은, 그 사이 슬롯이 다 차도 작업을 가져간다. 그래서 파드마다 최대 `WORKER_CONCURRENCY` 개의 작업이 `lag` 대신 `pending` 에서 슬롯을 기다릴 수 있다. 이 수는 워커 고루틴 총수로 묶이고, ADR-016 의 용량 관계(고루틴 총수 ≤ 슬롯 총합)에서는 거의 생기지 않는다. 2단계에서 `pending` 도 함께 그려 크기를 확인한다.

### 3.3 대기 수 (ADR-029)

- 끝난 항목은 `XACK` + `XDEL` 하므로 스트림 길이(`XLEN`) = 대기 + 처리 중(그룹 pending). **대기 수 = `XLEN` − pending**(0 미만이면 0). 둘 다 `XINFO GROUPS` · `XLEN` 으로 늘 정확히 읽힌다.
- **Redis 의 `lag` 는 쓰지 않는다.** 동시에 처리한 항목을 끝난 순서대로 `XDEL` 하면 Redis 가 lag 를 nil 로 주는 일이 잦다(T12 조사: 워커 1개 · 동시 4 · 순서 섞인 완료를 Redis 안에서 200회 시뮬레이션해 194회 nil, `XDEL` 없이는 0회. 정확한 발생 조건은 확인하지 않았다). 처음 설계(T3)는 "전달된 항목만 지우므로 유효" 로 보았으나 동시 처리 순서를 재현하지 않은 테스트였다.
- 그룹이나 스트림이 아직 없으면 대기 = `XLEN`(없으면 0), pending = 0.
- 수용 제어는 "확인 → `XADD`" 사이에 동시 요청이 몰리면 `MAX_QUEUE` 를 그 수만큼 넘을 수 있다. 상한이 아니라 **"근처로 묶는" 장치**로 받아들인다(Lua 로 원자화하지 않는다, `// yagni:`).
- 안전망: `XADD … MAXLEN ~ 10000`.

### 3.4 죽은 워커의 작업 회수

- 파드마다 회수 고루틴 1개가 `CLAIM_MIN_IDLE / 3` 마다 여유를 확인하고(§3.2-1), 있으면 `XAUTOCLAIM … min-idle=CLAIM_MIN_IDLE COUNT 1` 로 하트비트가 끊긴 작업 하나를 가져와 §3.2 의 3~6 을 그대로 한다.
- `XAUTOCLAIM` 은 이미 삭제된 ID 를 PEL 에서 스스로 치우고 목록으로 돌려준다(Redis 7). 안전을 위해 그 목록에 `XACK` 을 한 번 더 한다. `XAUTOCLAIM` 응답에는 전달 횟수가 없어서 `XPENDING` 으로 다시 읽는다.
- 작업 필드를 해석할 수 없는 항목은 `XACK` + `XDEL` 로 버리고 `ErrBadEntry` 를 낸다(PEL 에 남아 회수 루프를 계속 막지 않게).
- 전달 횟수가 `MAX_DELIVERIES`(3)를 넘으면 502 응답을 넣고 `Done`(`outcome="poisoned"`).
- 처리는 **최소 한 번**이다. 소유권 확인 하트비트로 중복은 드물지만 0 은 아니다. 게이트웨이는 첫 응답만 쓰고 뒤의 것은 orphan 으로 센다.

### 3.5 Redis 재시작

Redis 는 영속성이 없어(ADR-010) 재시작하면 스트림·그룹·슬롯·회로 상태가 모두 사라진다. `XREADGROUP` · `XAUTOCLAIM` 이 `NOGROUP` 오류를 받으면 `EnsureGroup` 을 다시 부르고 계속한다. 진행 중이던 요청은 응답을 못 받고 504 로 끝난다(의도한 한계).

### 3.6 스트림 작업 · 취소 · 워커 죽음 (ADR-038 ~ 045)

**읽은 직후(시도 전) 순서:** ① 높은 버전이면 돌려보냄 ② 취소 키가 이미 있으면 응답 없이 `Done`(`cancelled_total{phase="queued"}`) ③ 스트림이고 `Deliveries > 1` 이고 마커 `stream:{id}` 가 있으면 **다시 생성하지 않고** `abort`(epoch = `Deliveries`, `Seq` 1)를 넣고 `Done`(`outcome="stream_broken"`). 앞 워커가 이미 조각을 보냈다는 뜻이라 처음부터 다시 흘리면 클라이언트가 중복을 보기 때문이다(ADR-041).

**스트림 시도:** 후보 · 슬롯 · 폴백 루프는 §5 · §6 과 같고 `Chat` 대신 `ChatStream` 을 부른다.
- 첫 조각까지: 시간 상한 `min(ATTEMPT_TIMEOUT, 남은 마감)`. 이 구간의 실패 · 타임아웃만 폴백하고 회로 실패로 센다. `[DONE]` 만 오고 조각이 없으면 끊김으로 보고 폴백한다.
- 첫 조각 뒤: 폴백하지 않는다(ADR-006). 조각마다 `PushChunk`(`Seq` 0 에 `Backend` · `Attempts`, epoch = `Deliveries`). 조각 사이 `STREAM_IDLE_TIMEOUT`, 백엔드 호출 시작부터 `STREAM_MAX_DURATION` 상한. 작업 마감(`deadline_ms`)은 첫 조각 뒤에는 자르지 않는다(ADR-042).
- 끝: `io.EOF` → `end`(`Seq` = 마지막 조각 + 1). `ErrStreamBroken` · 읽기 오류 → `abort` + 회로 실패(`outcome="stream_broken"`). 무소식 · 전체 상한 → `abort`, 회로 실패 아님(`outcome="upstream_error"`). 취소 → 아무것도 넣지 않음. 어느 경우든 슬롯을 돌려주고 `Done`. `PushChunk` 가 실패하면 스트림을 멈추고 작업을 남긴다(회수되면 ③ 으로 `abort`).

**취소(ADR-038 · 044 · 045):** 게이트웨이가 종결 메시지(전체 응답 · `end` · `abort`)를 받지 못하고 나가면(클라이언트 끊김 · 504 · 쓰기 오류 · 넘침 · 무소식) `cancel:{id}` = `1` 을 `SET`(만료 `REQUEST_TIMEOUT + STREAM_MAX_DURATION`, 스트림 · 비스트리밍 모두). 워커 감시 고루틴이 이를 보면 작업 ctx 를 원인 `errCancelled` 와 함께 끊어 백엔드 요청을 닫는다. 취소된 작업은 응답을 넣지 않고 슬롯을 돌려준 뒤 `Done`(XACK + XDEL)하며 회로에는 실패로 세지 않는다(`jobs_total{outcome="cancelled"}`, `cancelled_total{phase}` = `queued` · `waiting`(첫 조각 전) · `streaming`). 하트비트로 소유권을 잃은 취소(`abandoned`)와는 구분한다.

**워커 죽음:** 하트비트가 끊기면 §3.4 로 다른 워커가 회수한다. 그 작업이 스트림이고 마커가 있으면 ③ 으로 `abort` 만 넣는다. 게이트웨이는 epoch 가 더 높은 `abort` 만 받아들인다(§4).

## 4. 응답 전달 (ADR-014)

- 게이트웨이는 `POD_NAME`(downward API)으로 `replies:{POD_NAME}` 를 자기 응답 List 로 쓴다.
- 파드당 **분배기 루프 하나**가 `BLPOP replies:{POD_NAME} 1` 을 돌며(go-redis 의 `BLPOP` 은 ctx 를 취소해도 진행 중인 1초 블록이 끝나야 돌아오므로, 종료는 최대 약 1초 늦다) 응답 `id` 로 `map[id]chan Reply`(버퍼 1)의 대기자에게 넘긴다. 대기자가 없으면(타임아웃·클라이언트 끊김·중복) 버리고 orphan 을 센다(전체 응답은 `orphan_replies_total`, 조각 · 끝 메시지는 `orphan_chunks_total`). 넘길 때 막히지 않는다. 꺼낸 메시지 수는 `dispatcher_pops_total`(ADR-048).
- 분배기의 `Ready()` 는 **루프가 도는지만** 본다. Redis 오류로 바뀌지 않는다(§10 readiness 와 같은 이유).
- 대기자는 **`XADD` 전에 등록**한다(응답이 등록보다 먼저 오는 경쟁 방지). `XADD` 가 실패하면 등록을 풀고 503.
- 워커는 `RPUSH`(분배기는 `BLPOP` 이라 **먼저 넣은 것이 먼저 나온다**, ADR-040) 뒤 `EXPIRE replies:{pod} REPLY_TTL`(60초). 죽은 게이트웨이 파드의 List 는 만료로 사라진다.

### 4.1 스트림 메시지 (ADR-037 · 040 · 041)

- `reply.Reply` 에 `Kind`(`""` = 전체 응답, `chunk`, `end`, `abort`) · `Seq`(0 부터) · `Epoch`(= `Deliveries`) · `Chunk`(SSE `data:` 뒤의 내용 그대로)를 더했다(모두 `omitempty` 라 옛 JSON 모양 유지). `abort` 는 `Chunk` 에 오류 JSON 을 싣는다.
- `PushChunk` 는 트랜잭션 없는 파이프라인으로 `RPUSH` + `EXPIRE`, `Seq` 0 이면 마커 `SET stream:{id} epoch EX REPLY_TTL` 도 같이 쓴다.
- **대기자:** 스트림은 `RegisterStream(id, 256)`. 보내기는 논블로킹이라 채널이 가득 차면 등록을 풀고 채널을 닫는다(끝 메시지 없이 닫힘 = 넘침, `stream_overflow_total`). 같은 파드의 다른 대기자는 막히지 않는다. 스트림 대기자는 `end` · `abort` · 전체 응답을 받을 때 등록을 푼다.
- **수신 규칙(`reply.StreamState`):** 처음 받은 메시지의 epoch 가 기준. 더 낮은 epoch 는 버린다(옛 워커). 더 높은 epoch 는 `abort` 만 받아들인다(회수한 워커가 마커를 보고 보낸 것). 같은 epoch 에서 `Seq` 가 기대값보다 작으면 중복이라 버리고, 크면 누락이라 `abort`(`stream_interrupted`)로 끝낸다. 첫 메시지가 `Seq > 0` 이면 앞부분 누락으로 `abort`. 첫 메시지 뒤의 전체 응답은 버린다.
- **Redis 쓰기량:** 조각마다 `RPUSH` + `EXPIRE` 한 번의 왕복이다(ADR-039 묶어 보내기는 측정 뒤 결정, `stream_redis_pushes_total` 로 센다).
- Redis 연결 수는 요청 수와 무관하게 파드당 (분배기 1 + 명령용 풀)로 고정된다.

## 5. 나눠 보내기 — 전역 슬롯 (ADR-008)

- 백엔드마다 Sorted Set `llmgw:slots:{backend}`. 멤버는 임대 토큰(`slots` 패키지가 만드는 난수), 점수는 만료 시각(ms, Redis `TIME` 기준이라 파드 시계와 무관).
- **`hasCapacity` (Lua, 예약 없음):** 후보마다 만료 임대를 지우고 `ZCARD < limit` 인 것이 하나라도 있으면 참.
- **`acquire` (Lua, 원자적):** 후보와 각자의 계층·한도를 받는다. 만료 임대를 지우고, **가장 낮은 계층 번호 안에서 빈 슬롯(`limit − ZCARD`)이 가장 많은** 백엔드에 `ZADD token now+SLOT_LEASE`. 동점이면 인자 순서. 없으면 `nil`.
- **`release`:** `ZREM`.
- **`renew`(Lua, ADR-043):** 그 토큰이 아직 살아 있을 때만 점수를 `now + SLOT_LEASE` 로 늘리고 참, 없으면(만료 · 반납) 거짓. 만료된 슬롯을 되살리지 않는다.
- 슬롯은 **작업을 읽은 뒤에** 얻으므로 쉬는 고루틴은 슬롯을 쥐지 않는다. 그래서 계층 우선이 지켜지고(낮은 부하에선 계층 1만 쓰임), 폴백하는 고루틴이 쉬는 고루틴 때문에 굶지 않는다.
- `SLOT_LEASE`(기본 15s)는 이제 설정이다. 스트림은 `ATTEMPT_TIMEOUT` 보다 길 수 있어 임대를 고정 길이로 두고, 슬롯을 쥔 동안 하트비트(`HEARTBEAT_INTERVAL` 5s)가 `Renew` 로 늘린다. 워커가 죽으면 갱신이 멈춰 `SLOT_LEASE` 뒤에 풀린다. `Renew` 가 거짓이면 워커는 경고 로그만 남기고 계속한다(§14).
- 백오프 상한 200ms 는 포화 때 슬롯이 풀리고 다시 쓰일 때까지 최대 200ms 의 빈틈을 만든다. 반납 알림(Pub/Sub)은 2단계 숫자를 보고 정한다(`// yagni:`).

### 5.1 같은 계층 안에서 점수로 고르기 (ADR-053 ~ 068, `ROUTING_MODE`)

계층 우선(가장 낮은 계층 번호)은 그대로이고, **같은 계층 안에서 누구를 고를지**만 바뀐다. 기본값은 `ROUTING_MODE=slots`(위 `acquire` 의 빈 슬롯 최대 규칙)이라 지표를 읽지 않는다. `score` 로 켠 워커만 아래 규칙을 쓴다.

- **지표 스냅샷(수집기가 씀, 계약은 `internal/slots/load.go`):** 키 `llmgw:load:{backend}` 해시. 필드 `waiting`(정수 ≥ 0) · `kv`(0 ~ 1) · `used`(쓸 때의 슬롯 임대 수 `ZCARD`) · `at`(Redis `TIME` ms) · `max_age`(ms, 그 백엔드 수집 주기 × 3). 키 TTL = `max_age`. 쓰기는 Lua `store.lua`(`slots.StoreLoad`) 하나로 원자적이다: 그 백엔드 슬롯 키의 만료 임대 정리 → `used = ZCARD` → `HSET` → `PEXPIRE`. 지표를 하나라도 못 얻거나 스크랩이 실패하면 **쓰지 않으므로** 키가 스스로 만료된다.
- **`acquire.lua` 입출력:** `KEYS[1..N]` 슬롯 키 + `KEYS[N+1..2N]` 같은 순서의 지표 키. `ARGV` = 임대 ms · 토큰 · 모드(0 slots · 1 score) · 가중치 a · b · c · 후보별 (계층, 한도). 반환 `{index, scored}`(index 0 = 없음). Go 에서는 `Pick` 이 `{Name, Token, Scored}` 를 돌려주고 `Acquire` 는 그것을 감싼다.
- **순서:** ① 만료 임대 정리, `free = limit − ZCARD`. ② `free > 0` 인 후보 중 가장 낮은 계층 T. 없으면 `nil`. ③ 모드가 slots 이거나 T 의 `free > 0` 후보 중 **하나라도 "지표 없음"** 이면 기존 규칙(`free` 최대, 동점은 설정 순서, `scored = 0`). ④ 아니면 점수로 고른다(`scored = 1`). ⑤ 고른 후보에 `ZADD` · `PEXPIRE`.
- **"지표 없음"(= 대체 조건):** 키 · 필드 없음, 숫자가 아님, NaN/Inf, `waiting` · `used` 음수, `max_age ≤ 0`, `at` 이 미래, `now − at > max_age`(낡음). `kv` 만 범위 밖이면 [0, 1] 로 자른다. `free = 0` 인 후보는 어차피 고르지 않으므로 그 후보의 지표 없음은 판단에서 뺀다. 그래서 수집기가 죽으면 최대 `max_age` 뒤 모든 워커가 자동으로 슬롯 방식이 된다(확인: e2e `TestStoppedCollectorFallsBackToSlots`).
- **점수:** `score = a·free/limit + b·(1 − q) + c·(1 − kv)`. 가중치 기본 `1,1,1`(`SCORE_WEIGHTS`). `q = min(1, west/limit)`, **추정 대기 `west = waiting + max(0, used_now − used_snap)`** — 스냅샷 이후 이 Redis 에서 새로 나간 만큼을 더해, 같은 스냅샷으로 연달아 고를 때 한 곳으로 쏠리지 않게 보정한다(보낸 만큼 점수가 내려가 번갈아 간다). 최대 점수를 고르되 `score > best + 1e-9` 일 때만 바꿔 동점(실수 오차 포함)은 설정 순서.
- **어느 쪽으로 골랐는지:** `llmgw_worker_picks_total{backend,by=score|slots}`(§9). 회로 차단 · 시도한 후보 빼기 · 폴백 흐름은 바뀌지 않는다.
- **언제 의미가 있나:** 슬롯 수가 백엔드의 실제 처리 능력과 다를 때다. 슬롯은 "내가 보낸 진행 중 수"만 알고, 점수는 백엔드가 말하는 대기열(`waiting`)과 KV 압력을 더 본다. 슬롯 한도가 실제 능력을 잘 반영하면(대기열이 안 생기면) 두 방식은 거의 같다(§14).

## 6. 폴백과 회로 차단 (ADR-009)

- **결과 분류:**

  | 백엔드 결과 | 처리 | 회로 차단 |
  | --- | --- | --- |
  | 2xx | 응답 | `Success` |
  | 4xx (429 제외) | 재시도 없이 그대로 응답 | `Success` (백엔드는 살아 있다) |
  | 429 | 다른 백엔드로 재시도 | 세지 않음 ("바쁨"이지 "고장"이 아님) |
  | 5xx · 연결 오류 · 시도 타임아웃 | 다른 백엔드로 재시도 | `Fail` |

- **시도 한도:** 요청당 `MAX_ATTEMPTS`(3), 그리고 `deadline_ms` 안에서만. 시도 타임아웃 = min(`ATTEMPT_TIMEOUT`, 남은 마감).
- **다음 후보:** 시도한 백엔드를 빼고 `acquire` 를 다시 한다. 같은 계층에 남은 백엔드가 있으면 거기로, 없으면 다음 계층으로.
- **회로 차단 (Redis 공유):**
  - `llmgw:cb:fail:{backend}` = 연속 실패 수. `INCR` 하면서 `EXPIRE BREAKER_WINDOW`(60초)를 건다. 오래전 실패가 쌓여 있다가 한 번의 실패로 열리는 일을 막는다. `Success` 면 `DEL`.
  - 연속 실패가 `BREAKER_FAILURES`(5)에 닿으면 `SET llmgw:cb:open:{backend} 1 PX BREAKER_OPEN`(10초) 하고 카운터를 지운다.
  - 열려 있는 동안 후보에서 빠진다. 만료되면 다시 후보가 된다(반열림 시험 호출 없음, 다시 실패하면 곧 다시 열림, `// yagni:`).
- **스트리밍:** 폴백 · 회로 판정은 **첫 조각까지**의 결과로 한다. 첫 조각 전 실패 · 타임아웃은 위 표와 같이 다른 백엔드로 재시도하고 `Fail` 로 센다. 첫 조각을 받은 뒤에는 폴백하지 않으며(ADR-006), 정상 종료는 `Success`, `ErrStreamBroken` · 읽기 오류는 `Fail`, 무소식 · 전체 상한은 세지 않는다. 클라이언트 취소는 실패로 세지 않는다.

## 7. 모의 백엔드 `mockllm`

- `POST /v1/chat/completions`, `GET /v1/models`, `GET /healthz`, `GET /metrics`, `PUT /admin/fault`.
- 응답은 결정적이다: 마지막 user 메시지로 만든 고정 문장, `usage` 토큰 수는 공백 단위 근사, `max_tokens` 를 지킨다.
- **스트림(`stream: true`):** `Content-Type: text/event-stream`. 기본 지연 + 지터 뒤 role 조각(내용 없음) → 단어(토큰)마다 `MOCK_PER_TOKEN_MS` 간격의 내용 조각 → `finish_reason` 조각 → (`stream_options.include_usage` 면) usage 조각 → `data: [DONE]`. 조각마다 `Flush`. 동시 한도 · `inflight` 는 스트림이 끝날 때까지 쥔다. 클라이언트가 끊으면 바로 멈추고 `code="499"` 로 센다. 내용 조각을 이으면 비스트리밍 응답의 내용과 같다.
- 지연 = `MOCK_LATENCY_MS` + 균등 지터(`MOCK_LATENCY_JITTER_MS`, `MOCK_SEED` 로 재현) + `MOCK_PER_TOKEN_MS` × 출력 토큰. 요청 ctx 가 끊기면 바로 멈춘다.
- 동시 처리가 `MOCK_MAX_CONCURRENCY` 를 넘으면 `MOCK_QUEUE_MAX = 0`(기본)이면 바로 429. 확률 `MOCK_FAIL_RATE` 로 500.
- **대기열(`MOCK_QUEUE_MAX` 1 ~ 256, ADR-059):** 처리 중 수가 `MOCK_MAX_CONCURRENCY` 이상이면 요청이 FIFO 대기열에 들어가 자리가 나면 처리된다(먼저 온 순서). 대기열도 차면 429(같은 본문). 대기 중 요청 ctx 가 끝나면 대기열에서 빠지고 `code="499"` 로 센다. 대기 시간은 사용자가 보는 지연(TTFT)에 더해진다. `0` 이면 위 기존 경로 그대로다.
- **vLLM 흉내 지표(ADR-061, 라벨 없음):** `vllm:num_requests_running`(처리 중) · `vllm:num_requests_waiting`(대기 중) · `vllm:kv_cache_usage_perc = min(1, Σ 처리 중 요청의 (프롬프트 토큰 + 지금까지 낸 출력 토큰) / MOCK_KV_CAPACITY_TOKENS)`. 출력 토큰은 스트림 조각 · 비스트림 지연의 진행에 맞춰 늘고(받는 순간 다 잡지 않는다), 요청이 어떻게 끝나든 되돌린다. 토큰 수는 공백 단위 단어 수 근사다. **이 세 이름은 `llmgw_` 규칙의 의도한 예외다** — 진짜 vLLM 과 같은 이름이라 수집기 파서가 모의 서버와 진짜 서버를 구분하지 않고 읽는다. `llmgw_mock_inflight` 는 **처리 중**만 센다(대기 제외).
- `PUT /admin/fault {"fail_rate":1,"latency_ms":…}` 로 재배포 없이 장애를 주입한다. 준 필드만 바뀌고(부분 갱신), `latency_ms` 는 기본 지연만 바꾼다(지터·토큰당은 그대로). 응답은 현재 값. 모르는 필드·범위 밖 값은 400. 스트림용으로 `stream_break_after`(N 번째 조각 뒤 `panic(http.ErrAbortHandler)` 로 연결을 끊음 · 지표 `code="broken"`) · `stream_stall_after`(N 번째 조각 뒤 클라이언트가 끊을 때까지 멈춤)가 있다(0 = 끔). `fail_rate` 는 첫 조각 전에만 작동한다.
- 처리 순서: 400/404 검증 → 동시 한도 429 → 실패 확률 500(지연 없이 즉시) → 지연 → 200. 클라이언트가 지연 중 끊으면 아무것도 쓰지 않고 `code="499"` 로 센다. Service 를 클러스터 밖에 열지 않는다. 이미지가 distroless(셸·curl 없음)라 클러스터에서는 `kubectl port-forward` 로 부른다.

## 8. 설정 (환경변수, 시작할 때 한 번 검증)

| 바이너리 | 변수 | 기본값 | 뜻 |
| --- | --- | --- | --- |
| 공통 | `REDIS_ADDR` | (필수) | `host:port` |
| 공통 | `POD_NAME` | 호스트 이름 | 소비자 이름 · 응답 List 이름. k8s 에선 downward API 로 넣는다. **Mac 에서 직접 실행할 땐 반드시 지정**한다(기본값이 기기 이름이라 로그에 남는다) |
| 공통 | `LOG_LEVEL` | `info` | slog 수준 |
| gateway | `LISTEN_ADDR` | `:8000` | API 리스너(`/v1/*` · `/healthz` · `/readyz`). `/metrics` 는 여기서 404 (ADR-079) |
| gateway | `METRICS_ADDR` | `:8002` | 지표 전용 리스너(`/metrics` 만). `LISTEN_ADDR` 과 같으면 시작할 때 설정 오류 |
| gateway | `MODEL_NAME` | `llmgw-default` | 클라이언트가 보는 모델 이름 |
| gateway | `MAX_QUEUE` | `200` | 대기 수(§3.3)가 이 값 이상이면 429 |
| gateway | `REQUEST_TIMEOUT` | `60s` | 요청 마감. 헤더 `X-Request-Timeout-Ms`(정수 ms, ≥ 1)가 더 짧으면 실효 마감 = 헤더 값으로 요청 ctx 와 작업 `DeadlineMS` 를 잡는다. 없음 · 정수 아님 · ≤ 0 · 더 큼은 무시(ADR-081). 취소 키 TTL 은 그대로 |
| gateway | `MAX_BODY_BYTES` | `1048576` | |
| gateway | `SHUTDOWN_DELAY` | `5s` | SIGTERM 뒤 readiness 를 내리고 새 요청을 받으며 기다리는 시간 |
| gateway · worker | `STREAM_IDLE_TIMEOUT` / `STREAM_MAX_DURATION` | `10s` / `35s` | 스트림 조각 사이 무소식 상한 / 스트림 전체 상한. 게이트웨이는 전체 상한에 5s 를 더해 쓴다. 검증: `IDLE` < `MAX`(gateway 는 `IDLE` > 0) |
| worker | `LISTEN_ADDR` | `:8001` | `/metrics` · `/healthz` 만 |
| worker | `BACKENDS` | (필수) | JSON 배열, 아래 |
| worker | `WORKER_CONCURRENCY` | `4` | 파드당 처리 고루틴 수 (ADR-016) |
| worker | `ATTEMPT_TIMEOUT` | `30s` | 시도 하나의 상한 |
| worker | `MAX_ATTEMPTS` | `3` | |
| worker | `BREAKER_FAILURES` / `BREAKER_OPEN` / `BREAKER_WINDOW` | `5` / `10s` / `60s` | |
| worker | `HEARTBEAT_INTERVAL` / `CLAIM_MIN_IDLE` | `5s` / `15s` | 검증: `CLAIM_MIN_IDLE` ≥ 3 × `HEARTBEAT_INTERVAL` |
| worker | `MAX_DELIVERIES` / `REPLY_TTL` | `3` / `60s` | |
| worker | `CONSUMER_GC_INTERVAL` / `CONSUMER_GC_IDLE` | `1m` / `10m` | 남은 소비자 정리 주기 · 기준(§15.6). 검증: `CONSUMER_GC_IDLE` ≥ 10 × `CLAIM_MIN_IDLE` |
| worker | `SLOT_LEASE` / `CANCEL_POLL_INTERVAL` | `15s` / `1s` | 슬롯 임대 길이(하트비트가 갱신) / 취소 키 확인 주기. 검증: `SLOT_LEASE` ≥ 2 × `HEARTBEAT_INTERVAL` |
| worker | `SHUTDOWN_TIMEOUT` | `40s` | 종료 때 진행 중 작업을 기다리는 상한. 넘으면 손을 떼고 회수에 맡긴다. 검증: `STREAM_MAX_DURATION + 5s` ≤ 이 값(0 이면 건너뜀 — 테스트가 죽은 워커를 흉내 낼 때) |
| worker | `ROUTING_MODE` | `slots` | 같은 계층 안 선택 규칙: `slots`(빈 슬롯 최대) \| `score`(§5.1). 그 밖의 값은 시작 실패 |
| worker | `SCORE_WEIGHTS` | `1,1,1` | 점수 가중치 a,b,c. 셋 다 유한 · ≥ 0 · 합 > 0, 개수가 3 이 아니면 시작 실패(`slots` 모드에선 쓰이지 않지만 시작 때 검사) |
| collector | `REDIS_ADDR` · `BACKENDS` | (필수) | 워커와 같은 `BACKENDS`(`url_env` · `model_env` 그대로) |
| collector | `LISTEN_ADDR` | `:8001` | `/metrics` · `/healthz` |
| collector | `COLLECT_INTERVAL` | `500ms` | 기본 수집 주기. 백엔드의 `metrics_interval` 이 덮어쓴다. 검증: 주기 ≥ 100ms |
| collector | `COLLECT_TIMEOUT` | 없음(주기 × 0.8) | 스크랩 하나의 상한. 검증: 타임아웃 < 주기 |
| mockllm | `LISTEN_ADDR` · `MOCK_MODEL` · `MOCK_LATENCY_MS` · `MOCK_LATENCY_JITTER_MS` · `MOCK_PER_TOKEN_MS` · `MOCK_MAX_CONCURRENCY` · `MOCK_FAIL_RATE` · `MOCK_SEED` · `MOCK_QUEUE_MAX` · `MOCK_KV_CAPACITY_TOKENS` | `:8000` · `mock-model` · `200` · `50` · `5` · `16` · `0` · `1` · `0` · `4096` | `MOCK_QUEUE_MAX` 는 0 ~ 256, `MOCK_KV_CAPACITY_TOKENS` 는 ≥ 1 |

**시간 값의 관계** (서로 어긋나면 시작할 때 오류로 종료):

- `SLOT_LEASE` ≥ 2 × `HEARTBEAT_INTERVAL` (갱신이 한 번 늦어도 임대가 끊기지 않는다). 임대는 더 이상 `ATTEMPT_TIMEOUT` 에 묶이지 않는다.
- `STREAM_IDLE_TIMEOUT` < `STREAM_MAX_DURATION`, 워커 `STREAM_MAX_DURATION` + 5s ≤ `SHUTDOWN_TIMEOUT`.
- `CLAIM_MIN_IDLE` ≥ 3 × `HEARTBEAT_INTERVAL` (하트비트를 두 번 놓쳐도 회수되지 않는다).
- `CONSUMER_GC_IDLE` ≥ 10 × `CLAIM_MIN_IDLE` (살아 있는 소비자는 짧은 주기로 읽으므로 걸리지 않는다).
- 워커 `terminationGracePeriodSeconds`(45) > `SHUTDOWN_TIMEOUT`(40).
- 게이트웨이 `terminationGracePeriodSeconds`(110) > `SHUTDOWN_DELAY`(5) + `Shutdown` 상한(`REQUEST_TIMEOUT` + `STREAM_MAX_DURATION` + 5s = 100). 게이트웨이는 첫 조각까지(`REQUEST_TIMEOUT`)와 스트림 전체(`STREAM_MAX_DURATION`)를 모두 쥘 수 있어서 75 에서 올렸다(ADR-042). (T6 리뷰에서 같으면 SIGKILL 과 겹침을 확인.)
- `REPLY_TTL`(60) ≥ `REQUEST_TIMEOUT` 은 필요 없다(응답 List 는 계속 비워지고, TTL 은 죽은 파드의 List 를 치우는 용도다).

`BACKENDS` 예 (ConfigMap, 1단계 local 오버레이):

```json
[
  {"name": "mock-a", "url": "http://mock-a:8000", "model": "mock-model", "tier": 1, "max_concurrency": 16},
  {"name": "mock-b", "url": "http://mock-b:8000", "model": "mock-model", "tier": 2, "max_concurrency": 16},
  {"name": "mock-c", "url": "http://mock-c:8000", "model": "mock-model", "tier": 2, "max_concurrency": 16}
]
```

- 필드: `name`(필수, 유일, `[a-z0-9-]+`) · `url` 또는 `url_env`(둘 중 정확히 하나) · `model` 또는 `model_env`(둘 중 정확히 하나) · `tier`(≥1) · `max_concurrency`(≥1) · `metrics_interval`(선택, 양의 Go duration 문자열, 수집기가 그 백엔드만 이 주기로 읽는다. 워커 · 게이트웨이도 이 필드를 받아들이되 쓰지는 않는다).
- 백엔드의 `max_concurrency` 는 그 서버의 `MOCK_MAX_CONCURRENCY` 이하로 둔다(같으면 429 가 나지 않는다).
- 워커는 백엔드로 보낼 때 요청의 `model` 을 그 백엔드의 `model` 로 바꾼다.
- 진짜 vLLM(`overlays/vllm`)은 `"url_env": "VLLM_URL"` · `"model_env": "VLLM_MODEL"` 로 주소와 서빙 이름을 Secret 에서 온 환경변수로 받는다(ADR-020). 값이 비면 오류에 키 이름만 나오고, 값은 오류 · 로그 어디에도 나오지 않는다. 예: `{"name": "vllm", "url_env": "VLLM_URL", "model_env": "VLLM_MODEL", "tier": 1, "max_concurrency": 2}` (`max_concurrency` 2 는 ADR-018 의 동시 2 상한).

## 9. 지표 (ADR-012, 접두사 `llmgw_`)

| 이름 | 종류 · 라벨 | 어디서 |
| --- | --- | --- |
| `llmgw_gateway_requests_total` | counter · `code` | gateway |
| `llmgw_gateway_request_duration_seconds` | histogram · `code` | gateway |
| `llmgw_gateway_queue_rejected_total` | counter | gateway |
| `llmgw_gateway_inflight` | gauge | gateway |
| `llmgw_gateway_orphan_replies_total` | counter (대기자 없는 전체 응답) | gateway |
| `llmgw_gateway_orphan_chunks_total` | counter (대기자 없는 조각 · 끝 메시지) | gateway |
| `llmgw_gateway_dispatcher_pops_total` | counter (분배기가 `BLPOP` 으로 꺼낸 메시지 수, ADR-048) | gateway |
| `llmgw_gateway_stream_overflow_total` | counter (분배기 채널 넘침) | gateway |
| `llmgw_gateway_stream_ttft_seconds` | histogram (요청 받음 → 첫 조각 `Flush`, ADR-047) | gateway |
| `llmgw_gateway_stream_inter_chunk_seconds` | histogram (클라이언트로 나간 조각 사이 간격) | gateway |
| `llmgw_gateway_stream_duration_seconds` | histogram (요청 받음 → 스트림 끝) | gateway |
| `llmgw_gateway_streams_total` | counter · `result`(done · upstream_error · client_cancel · timeout · idle_timeout · overflow, 첫 조각 전 결과도 셈) | gateway |
| `llmgw_gateway_stream_chunks_total` | counter (클라이언트로 flush 한 조각) | gateway |
| `llmgw_gateway_cancels_sent_total` | counter (취소 키를 쓴 횟수) | gateway |
| `llmgw_worker_jobs_total` | counter · `outcome`(ok · upstream_error · client_error · no_backend · expired · poisoned · abandoned · cancelled · stream_broken · unsupported_version) | worker |
| `llmgw_worker_stream_ttft_seconds` | histogram · `backend` (백엔드 호출 → 첫 조각, ADR-047) | worker |
| `llmgw_worker_stream_chunks_total` | counter · `backend` | worker |
| `llmgw_worker_stream_redis_pushes_total` | counter (조각 `PushChunk` 횟수, ADR-039) | worker |
| `llmgw_worker_cancelled_total` | counter · `phase`(queued · waiting · streaming) | worker |
| `llmgw_worker_queue_wait_seconds` | histogram (넣음 → 읽음) | worker |
| `llmgw_worker_capacity_waits_total` | counter (여유 확인 또는 시도 루프에서 슬롯이 없어 기다린 횟수) | worker |
| `llmgw_worker_backend_requests_total` | counter · `backend` · `result`(ok · client_error · busy · error · timeout) | worker |
| `llmgw_worker_backend_duration_seconds` | histogram · `backend` | worker |
| `llmgw_worker_fallbacks_total` | counter · `from` · `to` | worker |
| `llmgw_worker_breaker_opened_total` | counter · `backend` | worker |
| `llmgw_worker_reclaimed_total` | counter | worker |
| `llmgw_worker_consumers_deleted_total` | counter (남은 소비자 정리, 2단계 · ADR-026) | worker |
| `llmgw_gateway_redis_pool_{hits,misses,timeouts}_total` · `llmgw_gateway_redis_pool_{total,idle}_conns` | counter / gauge (go-redis `PoolStats`, 2단계 · ADR-025) | gateway |
| `llmgw_queue_lag` · `llmgw_queue_pending` | gauge (대기 = `XLEN − pending`(§3.3) · 처리 중. 스크랩 때 `XLEN` · `XINFO GROUPS`, 1s 타임아웃. 실패하면 그 스크랩에선 값 없음, 2단계 · R2) | gateway |
| `llmgw_gateway_client_deadline_total{applied}` | counter (`X-Request-Timeout-Ms` 가 있는 요청만. `yes` = 마감을 줄임, `ignored` = 무시됨, ADR-081) | gateway |
| `llmgw_queue_stats_errors_total` | counter (위 읽기 실패 횟수. 실패한 스크랩 다음 스크랩에 보인다) | gateway |
| `llmgw_worker_inflight` | gauge (처리 중인 작업, 2단계 · R2) | worker |
| `llmgw_worker_breaker_open{backend}` | gauge (스크랩 때 회로 상태 0/1, 2단계 · R2) | worker |
| `llmgw_worker_picks_total` | counter · `backend` · `by`(score · slots) — 백엔드를 점수로 골랐는지 슬롯 규칙으로 골랐는지(§5.1) | worker |
| `llmgw_collector_scrapes_total` | counter · `backend` · `result`(ok · error · missing) | collector |
| `llmgw_collector_scrape_seconds` | histogram · `backend` (스크랩 + Redis 쓰기) | collector |
| `llmgw_collector_load` | gauge · `backend` · `metric`(waiting · kv) — 마지막으로 Redis 에 쓴 값 | collector |
| `llmgw_mock_requests_total` · `llmgw_mock_inflight` | counter · `code`(499 = 클라이언트가 끊음) / gauge(처리 중만) | mockllm |
| `vllm:num_requests_running` · `vllm:num_requests_waiting` · `vllm:kv_cache_usage_perc` | gauge, 라벨 없음. **`llmgw_` 접두사 규칙의 예외** — 진짜 vLLM 과 같은 이름을 일부러 쓴다(§7) | mockllm (진짜 vLLM 도 같은 이름으로 냄) |

지표는 패키지가 전역 등록하지 않고, 생성자에 `prometheus.Registerer` 를 받아 등록한다(테스트가 자기 레지스트리로 값을 읽는다). Prometheus·Grafana 설치와 대시보드는 §15.

## 10. k8s 리소스 (ADR-010)

```
deploy/
  base/                     # 네임스페이스 llm-gateway
    kustomization.yaml
    namespace.yaml
    redis.yaml              # Deployment(1) + Service redis:6379
    gateway.yaml            # Deployment(2) + Service(LoadBalancer 18000→8000)
    worker.yaml             # Deployment(2), BACKENDS 는 ConfigMap 에서 (base 에는 모의 서버가 없다)
  overlays/
    local/                  # 1단계: mock-a(계층1) · mock-b · mock-c(계층2), 지연을 서로 다르게. 부하용 — 진짜 vLLM 이 없다
    vllm/                   # 1.5단계: local 위에 쌓음. BACKENDS 만 vllm(계층1) + mock-a/b/c(계층2)로 바꾸고, 워커에 Secret llm-gateway-vllm 의 VLLM_URL · VLLM_MODEL 을 secretKeyRef 로 주입
    load/ load-fixed12/ load-hpa/ load-keda/   # 2단계 부하 구성(§15.1)
  components/scale-keda/ · scale-cpu-hpa/      # 워커 확장 장치(§15.4)
  components/mock-backends/                    # 모의 vLLM mock-a/b/c Deployment(각 1) + Service (ADR-083). local · load 가 붙이고, 운영(gitops, §17)은 붙이지 않는다
  addons/keda/ · metrics-server/               # 공식 릴리스 YAML(버전 고정)
```

- **오버레이 두 개 (ADR-019):** 진짜 vLLM 은 `vllm` 오버레이에만 있다. `local` 에는 `vllm` · `VLLM_` 가 없어 부하 구성에서 진짜 서버로 요청이 갈 수 없다. `scripts/deploy-local.sh [local|vllm|load|load-fixed12|load-hpa|load-keda]` 가 배포하고, `vllm` 이면 `.env` 의 `VLLM_URL` · `VLLM_MODEL` 로 Secret 을 만든다(`--from-env-file` 로 읽어 명령줄 인자에도 값이 없음, 매니페스트 파일 없음, 값 출력 없음). Secret 이 없으면 워커 파드가 `CreateContainerConfigError` 가 된다.

- **이미지:** 오버레이는 `llm-gateway:dev` 를 쓴다. OrbStack k8s 는 Mac 의 Docker 이미지 저장소를 그대로 쓰므로 `docker build -t llm-gateway:dev` 후 `kubectl rollout restart` 면 된다(`imagePullPolicy: IfNotPresent`, 레지스트리 없음). 재시작은 우리 이미지의 Deployment 만 한다 — Redis 를 재시작하면 대기 중인 큐와 회로 상태가 지워진다(V2 에서 발견). `TODO(verify)`: 다음 배포 때 Redis 파드 나이가 유지되는지 확인. 추적 파일을 고치지 않으니 3단계 Argo CD 와 부딪히지 않는다. 3단계에서 CI 가 git 해시 태그로 레지스트리에 올리게 바꾼다. 공유 저장소 동작은 T8 에서 확인했다: `docker build` 한 이미지를 파드가 `Container image "llm-gateway:dev" already present on machine` 로 그대로 쓴다. 단 `USER` 는 숫자(`65532:65532`)여야 한다 — 이름(`nonroot`)이면 `runAsNonRoot` 검증이 `CreateContainerConfigError` 로 실패한다.
- **Redis:** `redis:7-alpine`, 인자 `--save "" --appendonly no --maxmemory 128mb --maxmemory-policy noeviction`. 메모리가 차면 쓰기를 거부(→ 503)하는 편이 큐를 몰래 버리는 것보다 낫다.
- **프로브:** gateway `/readyz`(분배기 동작 중이고 종료 중이 아님. **Redis 상태는 보지 않는다** — Redis 장애 때 모든 게이트웨이가 Endpoints 에서 빠져 연결 거부가 나가는 것보다, 받아서 503 JSON 을 주는 편이 낫다), `/healthz`(프로세스 살아 있음). worker `/healthz`. mock `/healthz`.
- **종료 순서:**
  - gateway: SIGTERM → readiness 내림 → `SHUTDOWN_DELAY`(5s) 동안 계속 받음(Endpoints 전파 지연 흡수, distroless 라 `preStop` 셸이 없어 앱이 직접 기다린다) → API 서버 `Shutdown`(진행 중 요청을 `REQUEST_TIMEOUT` + `STREAM_MAX_DURATION` + 5s 까지 기다림) → 지표 서버 `Shutdown`(API 가 다 닫힌 뒤, 그동안 `/metrics` 는 계속 스크랩된다) → 분배기 중지. `terminationGracePeriodSeconds: 110`. Redis 연결 풀은 32 로 고정한다(요청 수와 무관, ADR-014. 부하에서 풀 대기가 생기는지는 2단계에서 본다).
  - worker: SIGTERM → 새 여유 확인·읽기 중지 → 진행 중 작업(스트림은 `STREAM_MAX_DURATION` 35s 안에 끝남)을 `SHUTDOWN_TIMEOUT`(40s)까지 기다림 → 못 끝낸 것은 손을 뗀다(회수가 처리) → PEL 이 빈 소비자는 `XGROUP DELCONSUMER` 로 지운다(KEDA 로 파드가 늘고 줄 때 소비자 이름이 쌓이지 않게). `terminationGracePeriodSeconds: 45`.
- **자원 (작게, 규칙 9):** requests / limits — gateway·worker 50m·64Mi / 500m·128Mi, mock 20m·32Mi / 200m·64Mi, redis 50m·64Mi / 500m·192Mi. 1단계에 떠 있는 파드는 8개.
- **보안 기본:** 비루트, `readOnlyRootFilesystem: true`, distroless.
- **2단계:** worker 확장은 `components/scale-keda`(ScaledObject, §15.4)가 맡는다. gateway 는 고정 2(ADR-025).

## 11. 포트 (이 표가 단일 기준)

| 어디 | 포트 | 무엇 |
| --- | --- | --- |
| Mac → k8s | **18000** | gateway Service(LoadBalancer). OrbStack 이 localhost 로 열어 준다 (T8 에서 확인: `curl localhost:18000/readyz` → 200) |
| Mac (테스트 때만) | **16379** | 통합 테스트용 Redis 컨테이너 (ADR-013) |
| Mac (port-forward 때만) | 18101–18103 | mock-a/b/c 장애 주입 |
| Mac (k8s 없이 직접 실행할 때만) | 18001 | worker 지표 |
| Mac (port-forward 때만) | **19090** · **13000** | Prometheus · Grafana (2단계, §15). 파드 안은 9090 · 3000 이지만 Mac 쪽은 이 번호만 쓴다 |
| Mac (`scripts/loadtest.sh` 판정 때만, 잠깐) | **19190** | Prometheus port-forward (손으로 연 19090 과 겹치지 않게) |
| Mac (port-forward 때만) | **18443** | Argo CD 웹 UI (3단계, §16). 파드 안은 443 |
| 모델 서버 PC (k3s ServiceLB, WSL · tailnet) | **18000** · **18002** · **18003** | gateway API / gateway 지표(→ 파드 8002) / worker 지표(→ 파드 8001). weather-chat Prometheus 가 18002 · 18003 을 긁는다(§17) |
| 파드 안 | 8000 · 8002 · 8001 · 6379 | gateway API·mockllm / gateway 지표(`metrics`, ADR-079) / worker·collector 지표(collector 는 자기 파드 안 8001, 워커와 같은 번호지만 다른 파드) / redis |

쓰지 않는 포트: 8080 · 9108 · 9109 · 9090 · 3000 (첫 프로젝트).

## 12. 코드 구조

```
cmd/gateway  cmd/worker  cmd/mockllm  cmd/collector      # main: 설정 읽기 → 조립 → 실행 → 신호로 종료
internal/config     # 환경변수 읽기·검증 도우미
internal/openai     # 요청·응답·오류 타입, 검증, 오류 JSON 쓰기
internal/redistest  # 테스트 도우미: TEST_REDIS_ADDR 연결, 없으면 Skip, 테스트별 키 접두사, Eventually
internal/queue      # Stream: 그룹 · 넣기 · 읽기 · Done · 하트비트(소유권 확인) · 회수 · lag
internal/reply      # 응답 List: 넣기 · 조각 넣기 · 마커 · 취소 키 · 분배기 · StreamState(수신 규칙)
internal/slots      # 전역 슬롯 Lua: hasCapacity · acquire(점수 선택, §5.1) · renew · release · StoreLoad(지표 스냅샷 쓰기) · load.go(스냅샷 계약)
internal/breaker    # 회로 차단: Fail · Success · Open
internal/backend    # BACKENDS 파싱·검증, 백엔드 HTTP 호출(Chat · ChatStream), 결과 분류
internal/worker     # 처리 루프 · 회수 루프 · 종료
internal/gateway    # HTTP 핸들러 · 수용 제어 · 대기 · 종료
internal/mockllm    # 모의 서버 핸들러 · 장애 주입 · 대기열 · vLLM 흉내 지표
internal/collector  # 백엔드 /metrics 파서 · 백엔드별 수집 고루틴 → slots.StoreLoad
internal/e2e        # 프로세스 안 끝-끝 테스트 (진짜 Redis 필요)
```

의존 방향: `cmd → gateway·worker·mockllm·collector → queue·reply·slots·breaker·backend → openai·config`. 아래 층은 위 층을 import 하지 않는다. 모든 Redis 키 이름은 접두사(`llmgw:` 기본, 테스트는 임의 값)를 받아 만든다.

## 13. CPU 기준 HPA 가 맞지 않는 이유 (ADR-190-3, 2단계에서 숫자로 보강)

LLM 요청 처리 시간의 대부분은 백엔드(GPU) 응답을 **기다리는** 시간이다. 워커와 게이트웨이는 그동안 소켓만 붙잡고 CPU 를 거의 쓰지 않는다. 그래서 요청이 큐에 수백 개 쌓여도 워커 CPU 는 낮게 유지되어, CPU 기준 HPA 는 늘어나야 할 때 늘어나지 않는다. 실제로 부족한 것은 "백엔드 슬롯을 채울 워커"이고(ADR-016), 그 부족은 **큐의 lag** 로 바로 보인다. 그래서 스케일 기준은 lag 다(KEDA redis-streams). 2단계에서 같은 부하에 대해 CPU 사용률과 lag 를 나란히 그려 이 주장을 숫자로 보인다.

**2단계 결과 (V3, 모의 백엔드, 5xx 는 모든 런 0):**

| 구성 | 부하 | 200 | 429 | 처리량 | 수용 p95 | 워커 최대 | pod-seconds |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 워커 고정 2 | L1 계단 2→24 rps, 15분 | 3,468 | 7,697 | 3.9 rps | 15.2s | 2 | 1,800 |
| CPU HPA (70%) | L1 | 1,920 | 9,227 | 2.1 rps | 27.7s | **1** | 900 |
| KEDA (스트림 길이) | L1 | 11,062 | 100 | 12.3 rps | 4.2s | 12 | 5,905 |
| KEDA | L2 급증 3→20→3 rps | 7,174 | 268 | 9.2 rps | 4.5s | 12 | 4,540 |
| 워커 고정 12 | L2 | 7,443 | 0 | 9.5 rps | 3.0s | 12 | 9,360 |

- CPU HPA 는 두 시나리오에서 한 번도 늘지 않았다. 워커 CPU 는 최대 0.004 코어(요청 50m 의 8%)인데 대기는 상한 50 까지 찼다.
- KEDA 는 L1 처리량이 고정 2 의 3.2배, CPU HPA 의 5.8배. L2 에서 고정 12 처리량의 96% 를 pod-seconds 48% 로 냈다. 급증 뒤 첫 새 워커는 15초에 Ready, 12개까지 약 60초.
- L2 의 고정 2 · CPU HPA 런은 k6 가 요청을 다 못 보내(dropped) 무효 판정이다(측정 도구 문제, ADR-030). 방향은 L1 과 같다.
- 런 원본은 git 제외 폴더 `loadtest/results/` 에 있고, 판정 기준은 §15.5.

## 14. 알고 받아들인 한계

| 한계 | 왜 받아들이나 |
| --- | --- |
| 처리는 최소 한 번(드물게 같은 요청을 두 번 호출) | 소유권 확인 하트비트로 드물게 만들었고, 게이트웨이가 첫 응답만 쓴다 |
| 수용 제어가 동시 요청 수만큼 `MAX_QUEUE` 를 넘을 수 있다 | 상한이 아니라 근처로 묶는 장치. 원자화는 비용 대비 이득이 작다 |
| 포화 때 만료 작업이 여유가 생길 때까지 `lag` 에 남는다 | 여유가 생기면 슬롯 없이 바로 치워진다. 2단계 부하에서 영향을 숫자로 확인한다 |
| 모의 서버의 지표는 게이트웨이가 보낸 요청의 함수라, 진짜 vLLM 이 주는 "다른 클라이언트까지 포함한 독립 정보"가 아니다 | 모의 대기열 · KV 는 이 시스템이 보낸 부하로만 생긴다. 그래서 점수 방식의 이득은 모의 백엔드에서 **구성한 상황**(실제 능력과 슬롯 수가 다름)에서만 보이며, 진짜 vLLM 에서의 효과는 주장하지 않는다 |
| 진짜 vLLM 은 지표가 읽히는 것만 확인하고 분배 비교는 하지 않는다 | 모델 서버 PC 한 대 · 요청 부하를 걸지 않는 원칙. 분배 비교(V5)는 모의 백엔드로만 한다(ADR-064) |
| 분배 비교는 구성마다 **한 번씩** 측정한 값이다 | 반복 · 신뢰구간이 없어, 차이가 30초 구간별 퍼짐 안이면 "차이를 확인하지 못함"으로 적는다(§15.8) |
| 수집 주기만큼 낡은 지표로 고른다(기본 500ms, 진짜 vLLM 은 `metrics_interval` 5s) | `used_snap` 대비 보낸 만큼을 더하는 추정 대기(§5.1)로 보정하지만 다른 워커의 선택 직후 변화는 다음 수집까지 `used` 로만 보인다 |
| 슬롯 반납 후 최대 200ms 빈틈 | 반납 알림은 2단계 숫자를 보고 정한다 |
| Redis 재시작 시 진행 중 요청은 504 | 영속성 없음(ADR-010). 그룹은 자동 복구 |
| 게이트웨이 파드가 죽으면 그 파드의 대기 요청은 사라진다 | 클라이언트 연결도 같이 끊긴다(ADR-014) |
| KEDA 급증 첫 60초 429 가 21%(§15.5 기준 3 의 5% 미달) | 확장 정책이 15초마다 4개라 1 → 12 에 약 45 ~ 60초 걸린다(추정). 정책 조정 실험은 하지 않았다(ADR-030) |
| 큐에서 기다리다 취소된 작업이 읽힐 때까지 `XLEN`(= KEDA 신호) 을 부풀린다 | 취소 키는 워커가 읽을 때 확인하므로 그 전까지 남는다. 읽히면 응답 없이 바로 `Done`(ADR-050). 수용 제어의 대기 수도 같은 만큼 늘어난다 |
| 게이트웨이 파드가 죽으면 워커는 스트림 상한(`STREAM_MAX_DURATION`)까지 계속 생성한다 | 죽은 파드는 취소 키를 못 쓴다. 응답은 만료되는 List 로 가고 슬롯은 그동안 묶인다 |
| 이번 한 번의 섞인 버전 배포(ADR-049): 옛 워커는 버전 규칙이 없다 | 옛 워커가 `v=2` 작업을 처리하면 스트림 요청에 전체 응답(200)을 보낸다. 게이트웨이가 그 본문을 그대로 `text/event-stream` 으로 쓴다. 한 번 지나가면 사라진다 |
| 슬롯 `Renew` 가 거짓(임대 만료)이어도 워커는 경고만 남기고 계속한다 | 그 사이 다른 워커가 슬롯을 얻으면 백엔드 한도를 잠깐 넘을 수 있다. 정상 상태에선 하트비트 5s < 임대 15s 라 일어나지 않는다 |
| 높은 버전 작업을 같은 워커의 회수 루프가 다시 집어 `unsupported_version` 을 마감까지 여러 번 센다 | 처리는 하지 않고 PEL 에 남아 새 버전 워커가 가져간다. 지표만 부풀 뿐 정확성 문제는 없다 |
| 스트림 `requests_total{code}` 는 헤더를 확정할 때 200 으로 굳는다 | 상태 코드는 바꿀 수 없다. 중간 실패는 `streams_total{result}` 로 본다(§2.1) |
| 강제 종료된 워커 파드의 소비자 이름이 그룹에 남는다 | 정상 종료는 `DELCONSUMER` 로 지우지만 SIGKILL 은 못 한다(V1 에서 확인: pending 0 인 소비자 5개 잔존). 작업은 회수되니 정확성엔 문제없고, 목록만 길어진다. → 2단계에서 회수 루프가 정리한다(ADR-026, §15.6) |

## 15. 2단계: 관측 · 확장 · 부하 측정 (ADR-021 ~ 027)

부하는 **모의 백엔드에만** 건다(ADR-018). 진짜 vLLM 이 있는 `overlays/vllm` 은 이 절과 무관하다.

### 15.1 구성

```
deploy/
  monitoring/            # Prometheus 1 · Grafana 1 (ADR-021). 부하 때만 띄운다
  addons/                # KEDA · metrics-server 공식 릴리스 YAML(버전 고정, 저장소에 보관)
  components/
    scale-keda/          # worker ScaledObject (redis-streams streamLength, ADR-029)
    scale-cpu-hpa/       # worker HPA (CPU) — 비교 실험용
    collector/           # 수집기 Deployment 1 (§1, ADR-060) — vllm · load-score* 구성이 가져다 쓴다
  overlays/
    load/                # 부하 기준 구성: 보정한 모의 지연(15.3), 워커 고정 2
    load-hpa/            # load + scale-cpu-hpa
    load-keda/           # load + scale-keda
    load-fixed12/        # load + 워커 고정 12 (L2 비교용)
    load-score/          # 지표 기반 분배 비교(§15.8): 모의 3대 같은 계층 · 워커 4 고정 · collector · ROUTING_MODE=score
    load-score-slots/    # load-score 와 ROUTING_MODE=slots 만 다름
  loadtest/              # k6 Job · 스크립트 ConfigMap (ADR-023). 결과는 저장소 루트 loadtest/results/(git 제외)
```

- `load*` 오버레이는 `local` 과 같은 base 에 `mock-backends` 컴포넌트를 붙여 쓰고, 백엔드는 mock-a(계층 1) · mock-b · mock-c(계층 2)뿐이다. 확장 장치가 `replicas` 를 맡는 구성(`load-hpa` · `load-keda`)에서는 워커 Deployment 의 `replicas` 를 지워 `kubectl apply` 가 되돌리지 않게 한다.
- 설치물: KEDA **v2.21.2**(`deploy/addons/keda/v2.21.2.yaml`, 호환 표: k8s v1.34 ~ v1.36, ADR-022), metrics-server **v0.9.1**(`deploy/addons/metrics-server/v0.9.1.yaml`, 호환 표: k8s 1.34+). 둘 다 공식 릴리스 YAML 을 그대로 저장했다. `scripts/addons.sh up|down` 이 KEDA 를 `--server-side` 로 적용(CRD 가 커서), CRD Established · Deployment · APIService(`metrics.k8s.io` · `external.metrics.k8s.io`) Available 까지 기다린다. metrics-server 는 OrbStack(k8s v1.36.5)에서 `--kubelet-insecure-tls` 없이 그대로 뜬다(T12 실측, `kubectl top nodes` 값 나옴) — 그래서 kustomize 패치는 없다.
- **컴포넌트 네임스페이스:** `scale-*` 컴포넌트의 리소스는 `../load` 의 `namespace` 변환을 받지 못한다(T12 에서 ScaledObject 가 `default` 에 생겨 발견). `load-hpa` · `load-keda` 오버레이가 `namespace: llm-gateway` 를 직접 가진다.
- **부하 구성 오버레이:** `load` = base + §15.3 의 모의 지연 · `MOCK_PER_TOKEN_MS=10` · gateway `MAX_QUEUE=50` · 워커 `replicas: 2` · `worker-backends` 는 모의 셋만(`backends.json` 은 `local` 과 같은 내용의 사본). `load-fixed12` 는 `replicas: 12`. `load-hpa` · `load-keda` 는 컴포넌트가 워커의 `replicas` 를 JSON patch 로 지운다. `local` · `vllm` 은 그대로다.

### 15.2 관측 (ADR-021)

- **네임스페이스:** 관측 스택은 `llm-gateway-mon` 에 따로 둔다. 런마다 `llm-gateway` 를 지우고 새로 올려도(15.5) 시계열이 이어진다.
- **Prometheus:** 스크랩 5s, 보존 2일, 저장은 `emptyDir`, 메모리 한도 512Mi. 대상: 파드 라벨 `app in (gateway, worker, mock-a, mock-b, mock-c, collector)` 의 `/metrics`(포트 이름: gateway · worker · collector 는 `metrics`, mock 은 `http` — gateway 의 API 포트 `http` 는 긁지 않는다), kubelet 리소스 지표 `/metrics/resource`(컨테이너 CPU · 메모리 `container_*`, 노드 전체 `node_cpu_usage_seconds_total` · `node_memory_working_set_bytes` — ClusterRole 로 노드 프록시 읽기. OrbStack 의 `/metrics/cadvisor` 는 `machine_*` 만 내고 `container_*` 가 없어서 리소스 엔드포인트를 쓴다, T10 실측), KEDA 오퍼레이터 지표. k6 결과용 remote write 수신을 켠다. Service 는 ClusterIP.
- **Grafana:** 데이터소스 · 대시보드 JSON 은 프로비저닝. 익명 Viewer 만, 로그인 폼 끔. 관리자 비밀번호는 설치 스크립트가 무작위로 만들어 Secret 에 넣는다(저장소 · 출력에 없음). 메모리 한도 512Mi(256Mi 에서는 13.x 가 기동 중 OOMKilled, 기동 뒤 실측 약 440Mi 라 여유가 작다), Service 는 ClusterIP, port-forward 로만 연다(§11: 19090 · 13000). 화면을 캡처해 문서에 쓸 때는 노드 이름 · IP 가 안 보이는지 확인한다.
- **파일과 설치:** `deploy/monitoring/`(`prometheus.yaml` · `grafana.yaml` · `config/*`(ConfigMap 으로 생성, 내용이 바뀌면 이름 해시가 바뀌어 파드가 다시 뜬다) · `dashboards/llm-gateway.json`, uid `llm-gateway`, 데이터소스 uid `prom`). `scripts/monitoring.sh up|down|forward`. 이미지는 태그 + 다이제스트 고정: Prometheus `v3.17.0`, Grafana `13.3.3`. kubelet 리소스 지표는 `llm-gateway` · `llm-gateway-mon` · `keda` 네임스페이스와 노드 전체(`node_*`)만 남긴다(시리즈 수 절약, 실측 약 600 시리즈). 지표는 kubelet 이 10~15s 마다 갱신하므로 CPU 패널은 30s 창으로 rate 를 낸다. 모든 대상에서 `instance` 는 파드 이름 또는 `node` 로 바꿔 IP · 노드 이름을 남기지 않는다.
- **k6 지표 이름(공식 문서):** remote write 출력은 Counter → `k6_*_total`(`k6_http_reqs_total` · `k6_dropped_iterations_total`), Trend → `K6_PROMETHEUS_RW_TREND_STATS` 의 통계마다 `k6_http_req_duration_p95` 꼴. 대시보드는 `testid` 라벨로 런을 고르므로 T13 이 k6 에 `K6_PROMETHEUS_RW_LABELS=testid=<run_id>` 를 준다.
- **새 지표(§9 에 추가):** `llmgw_queue_lag` · `llmgw_queue_pending`(게이트웨이가 스크랩 때 `XINFO GROUPS` 로 읽는 게이지, 1s 타임아웃), `llmgw_worker_inflight`(워커가 처리 중인 작업), `llmgw_worker_breaker_open{backend}`(스크랩 때 회로 상태), 게이트웨이 Redis 풀 통계(ADR-025). 게이트웨이 지연 히스토그램 버킷에 3 · 4 · 6 · 8s 를 더한다(판정 기준 경계).
- **대시보드 한 장 (한 시간축):** ① k6 도착률 · 200 · 429 · 5xx · dropped ② 게이트웨이 p50 · p95 · p99(히스토그램) ③ 대기 · 처리 중(합 = KEDA 신호) · 워커 파드 수(`count(up{app="worker"} == 1)` — 종료 중인 파드도 잠깐 세는 근사) ④ 워커 CPU · 노드 CPU ⑤ 백엔드별 처리량 · 폴백 · 회로 ⑥ 게이트웨이 CPU · inflight · Redis 풀.
- **메모리 예산:** 관측 · KEDA · metrics-server · k6 를 합쳐 1.5~2.5GiB 늘어난다(R2 추정). 부하가 끝나면 모두 내린다.

### 15.3 모의 지연 보정 (ADR-027)

| | 기본 지연 | 지터 | 토큰당 | 계층 | 슬롯 |
| --- | --- | --- | --- | --- | --- |
| mock-a | 350ms | 50ms | 10ms | 1 | 16 |
| mock-b | 400ms | 60ms | 10ms | 2 | 16 |
| mock-c | 450ms | 70ms | 10ms | 2 | 16 |

- 근거: 진짜 vLLM 연결 확인 몇 건(3 토큰 0.37s, 16 토큰 0.68s, 32 토큰 0.65s). 건수가 적어 근사일 뿐이다.
- 모의 서버의 완성 토큰 수는 `min(응답 단어 수, max_tokens)` 이고 응답은 사용자 메시지를 되풀이하므로, k6 는 `max_tokens` 이상 단어의 프롬프트를 보낸다. `max_tokens` 는 64 · 128 · 256 을 고르게 섞는다(평균 약 150 토큰).
- 요청 하나 ≈ 0.35~0.45s + 0.64~2.56s → 평균 약 1.9s. **천장 ≈ 슬롯 48 ÷ 1.9s ≈ 25 rps.** 워커 2개(동시 8) ≈ 4 rps, 워커 12개(동시 48) ≈ 25 rps. ADR-016 의 관계(워커 12 × 4 = 슬롯 48)는 그대로다.
- `MAX_QUEUE` 는 리틀의 법칙으로 정한다: 대기 시간 ≈ 큐 길이 ÷ 처리량. 천장에서 대기를 2s 안팎으로 묶으려면 25 rps × 2s = **50**. `load*` 오버레이는 `MAX_QUEUE=50`.

### 15.4 확장 (ADR-016, 022, 025, 029)

- **워커 — KEDA `ScaledObject` (ADR-029):** redis-streams 트리거 하나 `streamLength: "4"`(스트림 `llmgw:jobs`, 주소 `redis.llm-gateway.svc.cluster.local:6379`). 스트림 길이 = 대기 + 처리 중 = 수요이므로 필요한 워커 수 = ⌈수요 ÷ 4⌉ — 바쁜 워커는 유지되고, 대기가 하나라도 생기면 그만큼 늘어난다. `minReplicaCount` 1, `maxReplicaCount` 12, `pollingInterval` 5s. `cooldownPeriod` 는 0 으로 내릴 때만 쓰이므로 두지 않는다. (ADR-028 의 lag · pending 두 트리거는 lag 가 nil 이 되고 `max()` 식에 빈틈이 있어 버렸다.)
- **KEDA 구현 메모(T12):** 생성된 HPA 이름은 `keda-hpa-worker`, `behavior` 는 설정값과 같다(`kubectl get hpa -o jsonpath` 로 확인). KEDA 오퍼레이터 지표는 파드 `app=keda-operator` · 포트 8080(`keda_scaler_metrics_value` 등)이며 관측 스택의 `keda` 잡이 그대로 긁는다.
- **안정화(`behavior`, 세 구성 공통):** 확장 — 안정화 0s, 15s 마다 최대 4개 추가. 축소 — 안정화 60s, 30s 마다 최대 50%. 기본값(축소 300s)이면 시나리오 안에서 축소가 안 보인다(R2 2번).
- **불변식:** 워커가 최대에 이르는 수요(4 × 12 = 48) < 첫 429 가 나는 수요(처리 중 48 + 대기 `MAX_QUEUE` 50 = 98). 최대로 늘어난 뒤에야 429 가 나가기 시작한다.
- **워커 — CPU HPA(비교용):** 같은 `behavior`, CPU 요청 50m 의 70%, 최소 1 · 최대 12. 요청값(50m)은 세 구성 모두 같다. 논거는 요청값이 아니라 "파드 CPU 는 그 파드의 처리량(최대 약 2.1 rps)에 비례하고, 큐가 얼마나 쌓였든 상한이 같다"는 점이다 — 그래서 CPU 는 대기 길이를 알려 주지 못한다(§13). 측정에서 워커 CPU 를 함께 그려 이 주장을 확인한다.
- **워커 — 고정 2(기준선) · 고정 12(L2 상한 참고).** 고정 12 와 KEDA 의 pod-seconds(파드 수 × 시간)를 비교해 비용도 적는다.
- **게이트웨이:** 고정 2(ADR-025). 병목이 아님을 15.2 ⑥ 으로 보인다.

### 15.5 부하와 판정 (ADR-023, 024)

- **k6:** `grafana/k6` Job(버전 고정, CPU 한도 1 · 메모리 512Mi), 도착률 고정(열린 모델), 단계마다 `stage` 태그. 결과는 Prometheus remote write(`testid` = run_id) + Job 로그의 끝 요약. 원본은 `loadtest/results/`(git 제외).
- **런 격리 (R2 4번):** 런마다 `llm-gateway` 네임스페이스를 지우고 해당 구성으로 새로 올린다(Redis · 모의 fault · HPA/ScaledObject 가 남지 않음). `scripts/loadtest.sh <구성> <시나리오>` 가 배포 → Ready 대기 → k6 Job → 요약 저장 → run_id 기록까지 한다.
- **실행 방법:** `scripts/monitoring.sh up`(load-hpa · load-keda 는 `scripts/addons.sh up` 도) 뒤 `scripts/loadtest.sh <load|load-fixed12|load-hpa|load-keda> <SMOKE|L1~L5>`. 결과는 `loadtest/results/<run_id>/`(`k6.log` · `summary.json` · `meta.json` · `workers.json` · `verdict.json`). 판정 쿼리는 `scripts/verdict.promql`(기준 번호별) 을 `scripts/verdict.py` 가 구간마다 돌린다. 연습용 `SMOKE`(2 rps 1분)는 판정 대상이 아니다. k6 는 `grafana/k6:2.4.0`(다이제스트 고정). `experimental-prometheus-rw` 출력은 k6 v3 에서 제거 예정이라는 경고가 뜬다(v2 에서는 동작).

| 시나리오 | 부하 | 구성 | 보려는 것 |
| --- | --- | --- | --- |
| L1 계단 | 2 → 6 → 12 → 18 → 24 rps, 단계마다 3분 | 고정 2 · CPU HPA · KEDA | 처리량이 워커 수를 따라가는가, 구성별 p95 · 429 |
| L2 급증 | 3 rps 2분 → 20 rps 5분 → 3 rps 6분 | 고정 2 · CPU HPA · KEDA · 고정 12 | 확장 · 축소 반응, 축소 중 5xx, pod-seconds |
| L3 천장 위 | 40 rps 3분 | KEDA | 넘친 만큼 빠른 429, 수용된 요청 p95 유지 |
| L4 장애 중 부하 | 12 rps 6분, 2분째 mock-a `fail_rate=1` · 4분째 해제(k6 가 시간에 맞춰 mock-a admin 호출) | KEDA | 폴백 · 회로 · 회복이 부하 중에도 5xx 없이. mock-a 없을 때 천장 ≈ 16 rps 라 12 rps 로 둔다 |
| L5 오래 버티기 | 15 rps 20분 | KEDA | 출렁임 없이 워커 수가 안정되는가(R2 1번) |

**판정 기준 (부하 전에 고정, ADR-024). 판정은 게이트웨이 히스토그램을 PromQL 로 구간 전체에 대해 계산하고(`histogram_quantile(0.95, sum by (le) (increase(...[구간])))`), k6 끝 요약으로 교차 확인한다.** 버킷 라벨은 `le="4.0"` 꼴로 노출된다(T10 실측). 노드 CPU 사용률은 `rate(node_cpu_usage_seconds_total[30s]) / <노드 코어 수>`.

0. **전제(아니면 그 런은 무효):** k6 `dropped_iterations` 0, 노드 CPU 85% 초과가 30초 이상 이어지지 않음.
1. **천장 아래(≤ 20 rps), KEDA, 확장이 끝난 구간(단계 시작 60초 뒤부터):** 5xx 0.1% 미만, 429 0, 수용된 요청 p95 ≤ 4s · p99 ≤ 6s.
2. **천장 위(L3):** 5xx 0.1% 미만. 넘친 요청은 429 로 빨리 거절(429 p95 ≤ 100ms). 수용된 요청 p95 ≤ 6s(4s + 큐 대기 상한 2s, 15.3).
3. **확장 반응(L2, KEDA):** 급증 시작 → 첫 새 워커 Ready ≤ 45s. 급증 첫 60초 동안 429 ≤ 5% 는 허용, 그 뒤는 기준 1. 축소 중 5xx 0.
4. **비교(L1 · L2):** 같은 부하에서 KEDA 처리량 > 고정 2, KEDA pod-seconds < 고정 12, CPU HPA 는 lag 가 쌓여도 덜 늘어남을 워커 CPU 와 함께 보인다(§13).
5. **안정(L5):** 마지막 15분 동안 워커 수 변동 ±1 이내, 기준 1 충족.
6. **게이트웨이(ADR-025):** 전 구간에서 게이트웨이 CPU < 한도의 50%, Redis 풀 timeouts 0.

기준을 못 넘으면 고치지 않고 그대로 적은 뒤, 원인과 다음 조치를 따로 정한다. 수용 제어는 "lag 확인 → XADD" 가 원자적이지 않아 순간적으로 `MAX_QUEUE` 를 조금 넘을 수 있다(§14).

### 15.6 남은 소비자 정리 (ADR-026)

워커마다 별도 고루틴이 `CONSUMER_GC_INTERVAL`(1분)마다 `XINFO CONSUMERS` 를 보고, pending 0 이고 `CONSUMER_GC_IDLE`(10분) 이상 조용한 소비자를 `delconsumer.lua`(pending 0 일 때만 지움)로 지운다. 자기 파드의 소비자 이름은 건드리지 않는다. 지운 수는 `llmgw_worker_consumers_deleted_total`, 로그에 `consumer` 이름.

- **기준은 `idle`(마지막 접근 이후 시간)이다. `inactive`(마지막 *성공한* 읽기)는 쓰지 않는다.** Redis 7.4 에서 관찰: 빈 큐에서 `XREADGROUP BLOCK` 이 시간 초과만 반복하는 살아 있는 소비자는 `idle` ≈ 1s 이하로 계속 초기화되고 `inactive` 는 -1(성공한 읽기 없음)이다. `inactive` 를 쓰면 일이 없을 뿐인 살아 있는 소비자(와 -1 인 새 소비자)를 지우게 된다. 프로세스가 사라진 소비자만 `idle` 이 계속 커진다.
- **BLOCK 중 삭제(R2 10번, 확인함):** `XREADGROUP BLOCK` 으로 기다리는 소비자를 `XGROUP DELCONSUMER`(`DeleteConsumer`)로 지운 뒤 작업을 넣으면, 그 블록된 읽기가 작업을 정상으로 받고 소비자는 다시 만들어진다(관찰: 작업 1개, 두 번째 전달 없음, pending 1). 작업 유실 · 이중 처리가 없다. (`TestDeleteConsumerWhileBlocked`)

### 15.7 스트리밍 측정 (V4, ADR-039 · 047 · 048 · 051)

`scripts/loadtest.sh load-keda STREAM` 한 번(6 rps 2분 → 12 rps 2분, 모의 백엔드 3대, run_id `20261218-073350-load-keda-stream`). 상세는 `docs/sessions/V4.md`.

| 항목 | p50 | p95 |
| --- | --- | --- |
| 게이트웨이 TTFT(요청 받음 → 첫 조각 Flush, 사용자가 느끼는 값) | 0.43s | 4.87s |
| 워커 TTFT(백엔드 호출 → 첫 조각) | 0.38s | 0.50s |
| 차이 = 큐 대기 + 전달 | 0.05s | 4.37s |
| 조각 간격(게이트웨이) | 16.8ms | 24.2ms |
| 스트림 길이 | 2.40s | 8.20s |

- 응답 200 2136 · 429 26(1.2%) · 5xx 0, `[DONE]` 누락 0, 결과 `done` 외 0(취소 · orphan · 넘침 0). 워커 1 → 7(12개 상한에 닿지 않음), 노드 CPU 최대 11%.
- **TTFT 의 꼬리는 게이트웨이가 아니라 큐 대기다.** p50 에서는 게이트웨이가 더한 지연이 0.05s 뿐이고, p95 의 4.4s 는 12 rps 로 오른 직후 워커가 늘기 전에 쌓인 대기로 본다(구간별로 나눠 확인하지는 않음, `TODO(verify)`). 429 26건도 같은 순간이다(§14 의 급증 첫 구간과 같은 현상).
- **조각마다 보내기(ADR-039) · 분배기 하나씩 꺼내기(ADR-048)는 그대로 둔다.** 12 rps 에서 워커의 조각 push 약 1,800/s(최대 1,911/s), 분배기 pop 파드당 최대 1,032/s, Redis CPU 최대 0.115 코어. 넘침 · orphan 이 0 이라 묶음 · `BLMPOP` 을 넣을 숫자가 나오지 않았다.
- 게이트웨이 조각 수가 워커 합보다 약 3.5% 많게 잡힌 것은 워커 파드가 늘며 새 시계열의 앞부분이 `increase` 에 잡히지 않은 탓으로 본다(`TODO(verify)`).

### 15.8 지표 기반 분배 비교 (V5, ADR-053 ~ 068)

**무엇을 비교하나.** 같은 계층의 모의 백엔드 셋(mock-a · mock-b · mock-c)에 같은 부하를 걸고, 워커의 `ROUTING_MODE` 만 `slots`(`load-score-slots`) ↔ `score`(`load-score`) 로 바꾼다. 둘의 차이는 `ROUTING_MODE` 한 줄이다.

**구성(`deploy/overlays/load-score`):** 모의 3대 모두 계층 1, 슬롯 한도 각 16, `MOCK_QUEUE_MAX` 16. `mock-c` 만 실제 처리 능력이 작다(`MOCK_MAX_CONCURRENCY` 2 · `MOCK_KV_CAPACITY_TOKENS` 1024, mock-a · b 는 16 · 4096) — 슬롯 한도(16)가 실제 능력(2)을 과대평가하는 상황을 일부러 만든 것이다. 워커 4개 고정(KEDA 없음 · `WORKER_CONCURRENCY` 4), collector 1개(`COLLECT_INTERVAL` 기본). 진짜 vLLM 은 쓰지 않는다.

**부하(k6 `MIX`):** 스트림, `constant-arrival-rate` 4 rps 300초(앞 30초는 판정에서 뺀다). 요청 i 는 `i % 10 < 3` 이면 긴 요청(`max_tokens` 512), 아니면 짧은 요청(32), 프롬프트 고정(70 : 30). 요약에 짧은 · 긴 요청별 TTFT 를 따로 남긴다. 모의 지연(§15.3) 기준 짧은 요청 ≈ 0.72s · 긴 요청 ≈ 5.5s, 평균 ≈ 2.15s 라 평균 동시 ≈ 8.6, 워커 동시 상한 16 대비 가동률 ≈ 0.54 이다. 실행: `scripts/loadtest.sh load-score-slots MIX` → `scripts/loadtest.sh load-score MIX`(`scripts/monitoring.sh up` 뒤).

**판정(돌리기 전에 고정, 30초 이후 구간):**

| 판정 | 조건 |
| --- | --- |
| 효과 있음 | 점수 방식의 `mock-c` 비중이 지금 방식보다 5%p 이상 낮고, 워커 TTFT(`llmgw_worker_stream_ttft_seconds`, 전체) 평균이 15% 이상 낮다 |
| 차이를 확인하지 못함 | 둘 중 하나라도 30초 구간별 퍼짐(최대 − 최소) 안에 들어간다 |
| 작은 개선(1회라 불확실) | 그 밖 |

선행 확인: 지금 방식 런 중 `mock-c` 의 `vllm:num_requests_waiting > 0` 인 순간이 있어야 한다(없으면 측정 무효).

**스크랩:** `deploy/monitoring/config/prometheus.yml` 에 `collector`(파드 안 8001)가 대상으로 들어가 `llmgw_collector_*` 를 읽는다. 모의 백엔드 파드의 `vllm:*` 는 기존 모의 서버 스크랩이 그대로 읽는다(판정용 `vllm:num_requests_waiting` 의 `mock-c` 값). 수집기가 Redis 에 쓴 값은 `llmgw_collector_load` 로도 볼 수 있다.

**결과(V5, 각 1번, 앞 30초 제외 · 상세 `docs/sessions/V5.md`):**

| 항목 | load-score-slots | load-score |
| --- | --- | --- |
| `mock-c` 비중 (30초 구간 범위) | 23.4% (19.2 ~ 26.0%) | **14.6%** (11.0 ~ 19.2%) |
| 워커 TTFT 평균 · p50 · p95 | 0.834 · 0.413 · 2.459s | **0.653** · 0.389 · 1.549s |
| 30초 구간 평균 TTFT 범위 | 0.747 ~ 0.914s | 0.577 ~ 0.708s |
| k6 짧은 요청 TTFT p50 · p95 | 417 · 4,380ms | 418 · **1,088ms** |
| k6 긴 요청 TTFT p50 · p95 | 416 · 1,694ms | 414 · 1,144ms |
| 429 · `fallbacks_total` · `backend_requests{result=busy}` | 0 · 0 · 0 | 0 · 0 · 0 |
| `mock-c` `waiting` 최대 | 3 | 2 |
| `picks_total{by}` | slots 1,080 | score 1,080 |
| 노드 CPU 최대 | 6.6% | 6.5% |

판정: **효과 있음(1회).** `mock-c` 비중 −8.9%p, 워커 TTFT 평균 −21.7% 로 두 기준을 넘고, 30초 구간별 평균 TTFT 범위가 두 런에서 겹치지 않는다. 한계: 점수는 느린 백엔드로 가는 **비중**을 줄일 뿐, 그리로 간 요청의 꼬리(`mock-c` p95 7.8s → 8.9s)는 줄이지 않는다 — 0.5초 스냅샷 사이에 몰리는 요청은 보정(`used_now − used_snap`)이 일부만 덮는다.

**끝-끝 테스트(`internal/e2e/score_test.go`, 프로세스 안, 수집 주기 100ms):** 같은 계층의 모의 둘 — 하나는 처리 1 · 대기열, 슬롯 한도는 더 크게 — 에서 같은 요청 48개를 보내 점수 방식이 대기열 쪽 비중을 슬롯 방식보다 15%p 이상 낮춘다(관측: 슬롯 100% · 점수 약 31%) / 수집기를 멈추면 스냅샷이 `max_age` 뒤 사라지고 `picks_total{by=slots}` 만 오른다 / 기본 모드는 지표가 있어도 `by=slots` 만 오른다.

## 16. 3단계: CI · GitOps 배포 (ADR-031 ~ 033)

```mermaid
flowchart LR
  dev[Mac 한 대<br/>git push] --> gh[GitHub main]
  gh --> ci{{GitHub Actions}}
  ci -->|1 gofmt · vet · test -race<br/>Redis 서비스 컨테이너| ci
  ci -->|2 이미지 amd64 · arm64| ghcr[(GHCR<br/>ghcr.io/저장소:SHA)]
  ci -->|3 overlays/gitops 의 newTag 커밋| gh
  argo[Argo CD<br/>OrbStack k8s] -->|감시 · 동기화| gh
  argo -->|apply| ns[llm-gateway 네임스페이스]
  ns -->|이미지 받기| ghcr
```

### 16.1 CI (`.github/workflows/ci.yml`)
- **언제:** `main` 푸시와 PR. `main` 푸시 중 `deploy/overlays/gitops/**` · `docs/**` · `*.md` 만 바뀐 것은 무시한다(봇 커밋으로 다시 돌지 않게. `GITHUB_TOKEN` 으로 만든 푸시는 원래 워크플로를 부르지 않지만 이중으로 막는다).
- **test:** `go.mod` 의 Go 버전, `gofmt -l` 이 비어야 함, `go vet ./...`, `go test -race ./...`. Redis 는 서비스 컨테이너(`redis:7.4`)로 띄우고 `TEST_REDIS_ADDR` 로 넘긴다 — 로컬의 16379 컨테이너와 같은 역할(ADR-013).
- **image (main 푸시만, test 통과 뒤):** `ghcr.io/<저장소>:<커밋 SHA>` 로 `linux/amd64` · `linux/arm64` 이미지를 푸시한다. Mac 한 대(Apple Silicon)의 OrbStack 은 arm64 라 둘 다 필요하다. Go 는 교차 컴파일이 되므로 Dockerfile 빌드 단계를 `--platform=$BUILDPLATFORM` 으로 두고 `GOARCH=$TARGETARCH` 로 빌드한다(QEMU 에뮬레이션 없이 빠르다).
- **bump (image 뒤):** `deploy/overlays/gitops/kustomization.yaml` 의 `images[].newTag` 를 커밋 SHA 로 바꿔 커밋 · 푸시한다(ADR-032). 동시 실행은 `concurrency` 로 한 줄 세운다.
- **권한:** 워크플로 기본은 `contents: read`, image 잡만 `packages: write`, bump 잡만 `contents: write`. 외부 액션은 커밋 SHA 로 고정하고 버전을 주석으로 적는다.
- **GHCR 공개 여부:** 첫 실행(2026-12-17) 뒤 인증 없이 이미지 매니페스트를 받을 수 있었다(공개 저장소에 연결된 패키지). 따로 공개로 바꾸는 단계는 필요 없었다.

### 16.2 GitOps 배포 (Argo CD)
- `deploy/overlays/gitops/`: `overlays/local`(모의 서버만) 위에 이미지만 `ghcr.io/<저장소>` 로 바꾼다. 진짜 vLLM · 부하 구성은 Argo CD 로 배포하지 않는다(Secret 을 git 에 둘 수 없고, 부하는 측정 때만). **→ 운영 전환 뒤에는 §17 이 기준이다**(gitops = 진짜 vLLM 하나짜리 운영 구성, Secret 은 손으로, ADR-075 · 083 · 085). 이 절의 나머지는 Mac 시연 기록으로 남긴다.
- `deploy/argocd/application.yaml`: 저장소 `main` 의 `deploy/overlays/gitops` 를 `llm-gateway` 네임스페이스로. 자동 동기화 · `prune` · `selfHeal`.
- `deploy/addons/argocd/`: 공식 `install.yaml` v3.6.7 원본(`v3.6.7.yaml`) + `kustomization.yaml`(namespace `argocd`, dex · notifications `replicas: 0` 패치). CRD 가 커서 `server-side apply` 로 적용한다.
- `scripts/argocd.sh up | down | ui`: `up` 은 설치 → 준비 대기 → Application 적용. `down` 은 Application · `llm-gateway` 네임스페이스 → `argocd` 네임스페이스 → CRD · ClusterRole 순으로 지운다. `ui` 는 18443 port-forward 와 초기 admin 비밀번호를 얻는 명령만 안내한다(값은 출력하지 않음). 확인할 때만 켠다. 켜 둔 Argo CD 파드 메모리 합계는 약 250 ~ 320Mi(T15 두 번 측정).
- **로컬 배포와 같이 쓰지 않는다:** Argo CD 가 켜져 있으면 `selfHeal` 이 `deploy-local.sh` 의 변경을 되돌린다. 부하 측정 · vLLM 연결 때는 `argocd.sh down` 뒤에 `deploy-local.sh` 를 쓴다.

## 17. 운영: 모델 서버 PC 의 WSL k3s 와 weather-chat 연결 (ADR-069 ~ 086, R5 반영 · T28 매니페스트 · 스크립트 완료)

**한 줄:** 모델 서버 PC 의 WSL 안 k3s 단일 노드에 게이트웨이를 상시로 두고, vLLM 을 쓰는 클라이언트가 이 입구를 지난다. 첫 연결은 weather-chat 제보뿐이고, 실험 · 점검 스크립트와 요청 우선순위는 뒤로 미룬다(ADR-081). Mac 한 대는 개발 · 부하 측정용으로 남는다(ADR-072). **이 절이 운영의 기준이고, §16 의 Argo CD 내용은 Mac 시연 기록이다.**

```
weather-chat 제보 워커 (자기 큐 · 동시 8 · 대기 16 초과 폴백 · 8초 제한, 그대로)
   │  model = 서빙 이름(ADR-077), 헤더 X-Request-Timeout-Ms(ADR-081)
   ▼ :18000 (k3s ServiceLB, WSL 과 tailnet 까지, ADR-079)
 gateway 1 ─→ Redis 1 (저장 없음, ADR-085) ─→ worker 1 (동시 8) ─→ vLLM (같은 WSL, 지금 바인딩, ADR-080)
   │ 실패 = 502 · 504 · 429 · 503 · 404 → weather-chat 은 규칙 정리기로(ADR-078)
   ▼
 지표: gateway · worker 의 지표 전용 포트를 weather-chat Prometheus · Grafana 한 벌이 긁는다(ADR-073 · 079)
```

| 항목 | Mac 한 대 | 모델 서버 PC 운영 | 근거 |
| --- | --- | --- | --- |
| k8s | OrbStack 내장 | WSL 안 k3s — traefik · metrics-server · local-path · helm-controller 끔, ServiceLB 켬 | ADR-071 · 086 |
| 배포 | `deploy-local.sh`, Argo CD 는 시연 때만 | Argo CD 상시(applicationset 0 · UI 상시), `deploy/overlays/gitops` 동기화, main 푸시 = 운영 반영 | ADR-075 · 084 · 086 |
| 백엔드 | 모의 3대(`components/mock-backends`) ± 진짜 vLLM | 진짜 vLLM 하나, 계층 1, `max_concurrency` 8 | ADR-069 · 083 |
| 파드 | 구성별(KEDA 1 ~ 12 등) | gateway 1 · worker 1(`WORKER_CONCURRENCY` 8) · redis 1(Recreate · 태그 고정), 수집기 · KEDA 없음, PDB 없음 | ADR-076 · 085 |
| 모델 이름 | `llmgw-default` | Secret 의 서빙 이름(`MODEL_NAME` ← `VLLM_MODEL`) | ADR-077 |
| 대기 · 마감 | `MAX_QUEUE` 200 · `REQUEST_TIMEOUT` 60s | `MAX_QUEUE` ≈ 16, 마감 = min(60s, 헤더) | ADR-081 |
| 시도 제한 | `ATTEMPT_TIMEOUT` 30s | 실측 p99 × 약 1.2, 8초 미만 | ADR-082 |
| 관측 | `deploy/monitoring`(측정 때만) | weather-chat 것 한 벌 | ADR-073 |
| 부하 테스트 | 여기서 | 하지 않음 | ADR-018 · 072 |

**요청 하나의 길과 실패:** 제보 분석 요청(비스트림 · `response_format` json_schema · `max_tokens` 400)은 `model` 만 바뀌어(`rewriteModel`) vLLM 으로 간다. 백엔드가 하나라 재시도는 없다. 상태 코드: vLLM 실패 · 회로 열림 **502**, 대기 중 마감 **504**, 큐 가득 **429**, Redis 장애 **503**, 모델 이름 틀림 **404**. weather-chat 은 모두 규칙 정리기로 처리한다(ADR-078) — 그래서 404 처럼 "조용한 실패"를 지표로 잡는다(`requests_total{code="404"}` > 0 이면 실패). weather-chat 이 8초에 포기하고 연결을 닫으면 게이트웨이는 `code="499"` 로 세고 취소 키를 남기며, 워커가 약 1초 안에 vLLM 요청을 닫는다(§5). 마감 헤더가 오면 그보다 먼저 워커가 만료 작업을 버린다.

**바뀌는 코드 (명세에서 확정):** ① 게이트웨이 `/metrics` 를 API 와 다른 포트로(ADR-079) ② 마감 헤더 `X-Request-Timeout-Ms` 를 받아 작업 마감에 반영(ADR-081). 나머지는 매니페스트 · 스크립트 · 문서다: `components/mock-backends` 분리(다른 오버레이 렌더 출력 전 · 후 동일, ADR-083), 운영 gitops 오버레이, 운영 Secret 스크립트(값 출력 없음, 네임스페이스 먼저, 바꾼 뒤 `rollout restart`, ADR-085), k3s · Argo CD 설치 절차.

**검증 조건 (운영 PC, 순서대로):**
1. 일회용 파드에서 Secret 의 vLLM 주소 `/v1/models` 200(채팅 없음). 안 되면 워커 `hostNetwork`(ADR-080).
2. Argo CD `Synced/Healthy`, 파드 gateway · worker · redis 각 1.
3. 게이트웨이 경유 `response_format` 요청 1건 200(R5 `TODO(verify)`), 404 0건.
4. 8초 포기 → `cancelled_total` 증가, vLLM `num_requests_running` 이 3초 안에 내려감.
5. 지표 포트를 weather-chat Prometheus(컨테이너)에서 긁힘.
6. 재부팅 직후 vLLM 로딩 중 WSL `used` 최고값 기록 — 스왑에 닿으면 20GB(ADR-086). 재부팅 뒤 회로가 열렸다가 vLLM 이 뜨면 닫히는지.
7. 연결 전 · 후 weather-chat 의 vLLM 호출 시간 비교(게이트웨이가 더하는 지연).

**설치 절차 (모델 서버 PC 의 WSL, T28 — 실제 설치는 V6):**
1. **메모리:** `.wslconfig` 의 `memory` 를 확인한다(기본은 윈도우 메모리의 절반). 기준은 16GB 로 시작하고, 재부팅 직후 vLLM 로딩 피크가 스왑에 닿으면 20GB(ADR-086). 바꾼 뒤 `wsl --shutdown`.
2. **k3s 설치(버전 고정):** `K3S_VERSION` 은 설치 시점에 <https://github.com/k3s-io/k3s/releases> 에서 stable 을 골라 이 절에 적어 두고 그대로 재현한다. `TODO(verify)`: 아래 플래그 이름은 V6 에서 `k3s server --help` 로 확인한다.
   ```bash
   curl -sfL https://get.k3s.io | INSTALL_K3S_VERSION="$K3S_VERSION" sh -s - server \
     --disable traefik --disable metrics-server --disable local-storage --disable-helm-controller \
     --write-kubeconfig-mode 600
   ```
   ServiceLB 는 켜 둔 채다(18000 · 18002 · 18003 을 WSL 로 연다, ADR-079). `/etc/rancher/k3s/k3s.yaml` 은 root 전용이므로, 쓰는 사용자의 `~/.kube/config` 로 복사해 소유자를 바꾸고(`chmod 600`) 컨텍스트 이름(기본 `default`)을 `kubectl config get-contexts` 로 확인한다. 스크립트는 `KCTX`(기본 `default`)로 컨텍스트를 받는다.
3. **저장소와 `.env`:** 저장소를 받고 `.env` 에 `VLLM_URL` · `VLLM_MODEL` 을 둔다(키 이름은 `.env.example`). vLLM 주소는 "같은 WSL 의 지금 바인딩"으로 닿아야 한다(ADR-080).
4. **Secret:** `bash scripts/prod.sh secret` (네임스페이스 생성 포함, 값 출력 없음).
5. **도달 확인:** `bash scripts/prod.sh reach` → `vLLM /v1/models HTTP 200` 이어야 한다. 아니면 멈추고 보고한다(ADR-080 의 대안은 메인이 명세).
6. **Argo CD:** `KCTX=default bash scripts/argocd.sh up` — 공식 install.yaml 에 dex · notifications · applicationset 을 0 으로 한 패치를 얹고 `deploy/argocd/application.yaml` 을 적용한다. 이후 main 푸시 = 운영 반영(ADR-084). 운영 PC 에서 `argocd.sh down` 은 앱 네임스페이스까지 지우므로 쓰지 않는다.
7. **확인:** `KCTX=default bash scripts/prod.sh check` — 파드 gateway · worker · redis 각 1, Argo `Synced/Healthy`. Secret 을 바꾼 뒤에는 `prod.sh secret` → `prod.sh restart`.

운영 오버레이(`deploy/overlays/gitops`)의 이미지는 `ghcr.io/…/llm-gateway` 하나이고, `newTag` 줄이 정확히 하나라는 것이 CI bump 잡의 가정이다(ADR-084). Redis 는 `deploy/base/redis.yaml` 의 `image:` 에 `7.4.12-alpine` 으로 고정했고 `strategy: Recreate` 다. `ATTEMPT_TIMEOUT` 7s 는 임시값이며 V6 에서 p99 를 보고 고정한다(ADR-082, `TODO(verify)`).

**뒤로 미룬 것:** 요청 우선순위 · 클라이언트 식별 · 실험 스크립트 이전(ADR-081) · 상관 키(weather-chat 이 `X-Request-Id` 를 보내도 워커 로그의 `request_id` 는 job id — R5 지적 11) · 토큰 인증(ADR-079).
