# 진행 기록

최신 항목을 위에 둔다. 형식: `날짜 — 한 일 / 검증 결과 / 다음 할 일`.

## 2026-12-18 — vLLM 보강: 지표 기반 분배 구현과 측정 · weather-chat 연결 결정
- **한 일:** vLLM 지표(`num_requests_waiting` · `kv_cache_usage_perc`)로 백엔드를 고르는 분배를 설계(ADR-053 ~ 068, 조사 S1 · 리뷰 R4) → T21 모의 대기열 · 지표 / T22 수집기 / T23 acquire.lua 점수 / T24 배포 · k6 MIX / T25 e2e · 문서 → V5 비교 측정. weather-chat 을 게이트웨이에 연결하고 포트폴리오는 "저장소는 따로, 이야기는 하나"로 가기로 함(ADR-069). 상세는 `docs/sessions/S1.md` · `R4.md` · `T21.md` ~ `T25.md` · `V5.md`.
- **검증 결과:** `TEST_REDIS_ADDR=localhost:16379 go test -race -count=1 -v ./...` PASS 300 · FAIL 0 · SKIP 0. V5(MIX 4 rps 300초, 앞 30초 제외): `mock-c` 비중 23.4% → 14.6%, 워커 TTFT 평균 0.834 → 0.653s(−21.7%), k6 짧은 요청 TTFT p95 4.38 → 1.09s, 429 · 5xx 0 → 판정 「효과 있음(1회)」(architecture §15.8).
- **다음 할 일:** (끝남) 기본 분배 방식은 `slots` 유지(ADR-070), 진짜 vLLM 지표 읽힘 확인 — 5초 주기 `ok` 증가 · Redis 다섯 필드 · `PTTL` ≤ 15000 · 채팅 요청 0(`docs/sessions/V5.md` 추가). 남은 것: 푸시(승인 뒤). 그다음 ADR-069 순서 — 모델 서버 PC 의 WSL 로 이전 → weather-chat 연결. 후속: `TestAdmissionControl` 플레이크.

## 2026-12-18 — vLLM 보강: 스트리밍(SSE) 구현과 측정
- **한 일:** 여유 주간을 vLLM 보강에 쓰기로 하고(ADR-035) 첫 항목 스트리밍을 설계(ADR-036 ~ 039) → R3 리뷰(지적 16건) → 세부 결정 13건(ADR-040 ~ 052) → T16 전달 계약 · T17 모의 SSE · T18 워커 · T19 게이트웨이 · T20 e2e · k6 · 문서 → V4 측정. 상세는 `docs/sessions/R3.md` · `T16.md` ~ `T20.md` · `V4.md`.
- **검증 결과:** `TEST_REDIS_ADDR=localhost:16379 go test -race -count=1 -v ./...` PASS 227 · FAIL 0 · SKIP 0. V4(load-keda STREAM): 게이트웨이 TTFT p50 0.43s · p95 4.87s, 워커 TTFT p50 0.38s · p95 0.50s, 조각 간격 p95 24ms, 200 2136 · 429 26 · `[DONE]` 누락 0, 워커 1 → 7, 조각 push 최대 1,911/s · Redis CPU 최대 0.115 코어(architecture §15.7).
- **다음 할 일:** (끝남) 푸시, 진짜 vLLM 스트림 연결 확인 1건(200 · `vllm` · `[DONE]`, `docs/sessions/V4.md` 추가). 다음은 vLLM 보강의 다음 항목(지표 기반 분배 등)을 할지, 회고로 넘어갈지 사용자에게 묻는다.

## 2026-12-18 — D1 소개 README
- **한 일:** 결과 표현을 표 + mermaid 그래프로 정함(ADR-034). D1 으로 README 완성 — 핵심 결과 · 구성도 · V3 표와 그래프 셋 · 설계 판단 5개 · 실행 방법 · 한계. 상세는 `docs/sessions/D1.md`.
- **검증 결과:** 링크 5/6 존재(캡처 그림만 대기), 표 5행 §13 과 동일, README 의 실행 명령 그대로 실행(curl 200, Argo CD `Synced/Healthy` → down 깨끗), `go test -race ./...` 전부 ok, 공개 규칙 grep 0건.
- **다음 할 일:** 푸시 → GitHub 에서 mermaid 렌더 확인 → 사용자가 Argo CD 캡처(`docs/images/argocd.png`) → 3단계 마감.

## 2026-12-18 — T14 첫 CI 실행과 T15 Argo CD
- **한 일:** 푸시 뒤 첫 CI(test → image → bump) 성공, 봇이 gitops 태그 커밋. GHCR 이미지는 따로 공개하지 않아도 인증 없이 받아짐. T15 로 Argo CD v3.6.7 설치 · Application · `scripts/argocd.sh`. 상세는 `docs/sessions/T15.md`.
- **검증 결과:** `argocd.sh up` 37초 → `Synced/Healthy`, 이미지 5개 = gitops 태그, chat 200, selfHeal 2→5→2 1초, `down` 70초 뒤 네임스페이스 · CRD · ClusterRole 0. Argo CD 메모리 245 ~ 318Mi.
- **다음 할 일:** D1(README) 명세 작성 → D1. `TODO(verify)`: 새 태그를 Argo CD 가 받아 배포하는 끝-끝.

## 2026-12-17 — 3단계 설계와 T14 CI
- **한 일:** 3단계 결정 ADR-031(GHCR) · 032(CI 가 태그 커밋) · 033(Argo CD 전체 설치, 필요할 때만), architecture §16. T14 로 GitHub Actions(test → 다중 아키텍처 이미지 → gitops 태그 커밋), gitops 오버레이, Dockerfile 교차 컴파일. 상세는 `docs/sessions/T14.md`.
- **검증 결과:** 로컬 — `docker build` · `buildx --platform linux/amd64,linux/arm64` 성공, gitops 렌더 이미지 5개 GHCR, 로컬 배포 `readyz 200`. GitHub 실행은 아직.
- **다음 할 일:** 푸시 → CI 실행 확인 → GHCR 패키지 공개(사용자) → T15(Argo CD).

## 2026-12-17 — V3 측정과 2단계 마감 (ADR-030)
- **한 일:** L1 × {고정 2, CPU HPA, KEDA}, L2 × {고정 2, CPU HPA, KEDA, 고정 12} 7런(V3). 결과를 architecture §13 에 표로 옮김. 사용자 결정으로 V4 와 무효 런 재측정은 하지 않고 2단계를 닫음(ADR-030). k6 VU 상한(느린 구성 dropped)과 교차 확인 쿼리를 고침.
- **검증 결과:** KEDA L1 처리량 12.3 rps(고정 2 의 3.2배, CPU HPA 의 5.8배), CPU HPA 확장 0회(워커 CPU 최대 0.004 코어). KEDA L2 = 고정 12 처리량의 96%, pod-seconds 48%. 5xx 모든 런 0. L2 고정 2 · CPU HPA 는 dropped 로 무효. k6 수정은 `k6 inspect` 로 VU 값만 확인(`TODO(verify)`: 긴 런).
- **다음 할 일:** 3단계 설계 — GitHub Actions CI → Argo CD → README.

## 2026-12-17 — T13 k6 Job · 런 스크립트
- **한 일:** k6 2.4.0 Job · 시나리오 SMOKE · L1~L5, `scripts/loadtest.sh <구성> <시나리오>` 한 줄로 배포 → 부하 → 결과 → 판정(`verdict.json`). 메인이 판정 쿼리 2건(평균 · 큐 최대)과 HPA 대기 조건을 고침. 상세는 `docs/sessions/T13.md`.
- **검증 결과:** SMOKE 를 `load` · `load-keda` · `load-hpa` 에서 — 모두 200 약 120 · 5xx 0 · 429 0 · dropped 0, 판정 0 · 1 · 6 통과, k6 ↔ 게이트웨이 건수 차이 0%.
- **다음 할 일:** V3(L1 · L2 구성별 측정). 런 하나에 배포 약 3분 + 부하 길이.

## 2026-12-17 — T12 확장 장치 · 부하 구성 (ADR-029)
- **한 일:** KEDA v2.21.2 · metrics-server v0.9.1(버전 고정, 저장소 보관), `load` · `load-fixed12` · `load-hpa` · `load-keda`. 재검증에서 KEDA 가 확장하지 않는 런 → 부하 중 Redis `lag` 가 nil(KEDA 는 0)인 것과 ADR-028 식의 빈틈 → **ADR-029**: KEDA `streamLength` 4, 대기 수 = `XLEN − pending`. 상세는 `docs/sessions/T12.md`.
- **검증 결과:** 재배포 5초 뒤 동시 40 · 60초 → 워커 1 → 10(45초), 200 응답 2474건(이전 구성 420건), 2분 뒤 1로 축소. CPU HPA 는 같은 부하에서 1 고정(CPU 4~8%). `go test -race ./...` 전부 ok.
- **다음 할 일:** T13 k6 Job · 런 스크립트(배포 뒤 그룹 생성 · HPA 지표 확인을 대기 조건에 넣기).

## 2026-12-17 — T10 관측 스택
- **한 일:** Prometheus · Grafana 직접 매니페스트(`llm-gateway-mon`), 대시보드 한 장, `scripts/monitoring.sh`. Grafana 한도 512Mi, 컨테이너 지표는 kubelet `/metrics/resource`(OrbStack cAdvisor 에 `container_*` 없음). 상세는 `docs/sessions/T10.md`.
- **검증 결과:** 타깃 8개 up, T11 새 지표 값 확인, remote write 수신 400, Grafana 200 · 데이터소스 OK, 라벨에 IP 0. 관측 스택 메모리 약 500Mi.
- **다음 할 일:** T12 KEDA · metrics-server · load 오버레이(k8s 켜 둠, 네임스페이스는 지움).

## 2026-12-17 — T11 Go 지표 보강 · 남은 소비자 정리
- **한 일:** 큐 lag · pending 게이지, Redis 풀 통계, 버킷 3 · 4 · 6 · 8s, 워커 inflight · 회로 상태, 남은 소비자 정리(ADR-026, 기준 `idle`). 상세는 `docs/sessions/T11.md`.
- **검증 결과:** 메인 재실행 `go test -race -count=1 ./...` 전부 ok, `go vet` · `gofmt` 깨끗.
- **다음 할 일:** T10 클러스터 검증(k8s 켜야 함) → T12.

## 2026-12-17 — 2단계 설계와 R2 리뷰
- **결정:** ADR-021~027(관측 직접 매니페스트 · KEDA 공식 YAML · k6 Job + remote write · 목표 먼저 세 구성 비교 · 게이트웨이 고정 2 · 남은 소비자 정리 · 모의 지연 보정), R2 뒤 ADR-028(KEDA 신호 lag + pending).
- **R2 결과:** 지적 12건(높음 4). lag 단독 확장의 정상 상태 대기 · 출렁임, 기본 축소 안정화 300s, 판정 기준을 계산할 지표 부족, 런 사이 상태 오염 등. 숫자 검산(평균 1.9s · 천장 약 25 rps · `MAX_QUEUE` 50)은 맞음. 전부 architecture §15 에 반영. 상세는 `docs/sessions/R2.md`.
- **다음 할 일:** T10~T13 상세 명세 → T10 · T11 병렬.

## 2026-12-17 — V2 진짜 vLLM 폴백 시연 (1.5단계 마감)
- **결과:** vllm 이 먼저 받음(200 · 0.68s) → 동시 3건이면 2건 vllm · 1건 mock-a 로 넘침 → vllm 주소를 닫힌 포트로 바꾸면 순차 10건 모두 200 · mock-a(회로 열림 1, 폴백 5, 5xx 0) → 되돌리면 다시 vllm. 상세는 `docs/sessions/V2.md`.
- **진짜 vLLM 요청:** V2 5건, 1.5단계 합계 10건. 정리: 네임스페이스 삭제, k8s 끔.
- **후속 과제:** `scripts/deploy-local.sh` 가 Redis 까지 재시작해 재배포 때 큐 · 회로 상태가 사라진다. 그래서 회로가 스스로 닫히는 회복은 이번에 확인하지 못했다.
  → 같은 날 고침: 재시작 목록에서 Redis 를 뺌(`bash -n` 통과). 클러스터에서의 확인은 다음 배포 때(`TODO(verify)`).
- **다음 할 일:** 2단계(Prometheus · Grafana → KEDA → k6, 모의 백엔드로만).

## 2026-12-17 — 1.5단계: 진짜 vLLM 연결 (T9)
- **결정:** ADR-018(vLLM 연결을 앞당기되 부하 금지, 진짜 vLLM 에는 연결 확인만), ADR-019(vLLM 은 별도 `overlays/vllm` 에만), ADR-020(`model_env`).
- **한 일:** `.env` 의 `VLLM_URL` 형식 확인(값 없이), Mac 에서 연결 확인(`/v1/models` 200 · 18ms, 짧은 채팅 200 · 0.37s, 인증 없음, 컨텍스트 4096). T9 구현 → 메인이 Secret 생성 방식과 오버레이 중복 2건을 고침.
- **검증 결과:** k8s 에서 게이트웨이 → 워커 → 모델 서버 PC vLLM 요청 200 · `X-LLMGW-Backend: vllm`. 부하 구성(`local`)에 vllm 언급 0, 렌더링 · 저장소 · 배포 로그에 비밀값 흔적 0. 진짜 vLLM 요청 합계 5건. 상세는 `docs/sessions/T9.md`.
- **다음 할 일:** V2 진짜 vLLM 폴백 시연(지금 `vllm` 오버레이가 떠 있음) → 2단계.

## 2026-12-17 — 서브 세션 이력 정리
- **한 일:** `docs/sessions/` 에 R1 · T1~T8 · V1 기록 10개와 색인(ADR-017). CLAUDE.md 흐름에 「기록 → archive」 순서 추가. 서브 세션 9개 archive.
- **다음 할 일:** 2단계 설계 질문부터.

## 2026-12-16 — V1 클러스터 시나리오 검증 (1단계 마감)
- **환경:** OrbStack 내장 k8s, gateway 2 · worker 2(동시성 4) · mock-a(계층 1) · mock-b · mock-c(계층 2) · redis 1. `BREAKER_FAILURES` 5, `BREAKER_OPEN` 10s, `HEARTBEAT_INTERVAL` 5s, `CLAIM_MIN_IDLE` 15s, mock 지연 200ms.
- **1 계층 우선:** 순차 50회 → 200 × 50, 전부 mock-a, 요청당 0.24~0.29s.
- **3 장애:** mock-a `fail_rate=1` 뒤 순차 50회(20s) → 200 × 50, 전부 mock-b. 두 워커 합계 증가분: mock-a 오류 +10, 폴백 a→b +10, 회로 열림 +2, mock-b 성공 +50. 오류 10 = 회로가 열릴 때마다 연속 실패 5 × 2회. 열린 10s 동안 mock-a 호출 0.
- **4 회복:** fault 해제 뒤 약 4.0s(남은 `BREAKER_OPEN`)에 다시 mock-a. 이후 추가 오류 0, 마지막 20회 전부 mock-a.
- **6 워커 죽음:** mock-a 지연 20s 로 늘려 요청 1건을 걸고, `XPENDING` 으로 찾은 소유 파드를 `--grace-period=0 --force` 로 죽임 → 클라이언트 200(mock-a), 총 22.6s(처리 중 약 4s + 회수 대기 약 15s + 재처리). 살아남은 워커 `reclaimed_total` 1. 끝난 뒤 pending 0 · lag 0.
- **확인된 한계:** 강제 종료된 파드의 소비자 5개(pending 0)가 그룹에 남음 → architecture §14 에 적고, 정리 방법은 2단계 과제로. 일을 쥐지 않은 워커를 강제 종료했을 땐 소비자가 남지 않았음 — kubelet 이 SIGTERM 뒤 짧게 기다리는 사이 빈 워커는 `DELCONSUMER` 까지 끝낸 것으로 보임(`TODO(verify)`).
- **메인 재확인:** 파드 8개 Running · 재시작 0, consumers 15 중 죽은 파드 몫 5개(pending 0), 순차 10회 200 · 전부 mock-a. 저장소 파일 변경 없음.
- **1단계 결과:** 게이트웨이 + 모의 백엔드가 k8s 에서 큐잉 · 계층 우선 · 폴백 · 회로 차단 · 회복 · 회수까지 동작. 5xx 0건.
- **다음 할 일:** 2단계 — Prometheus · Grafana → KEDA → k6. 태스크로 쪼개기 전에 설계 질문부터.

## 2026-12-16 — T8 컨테이너 · k8s 배포 (1단계 구현 끝)
- **한 일:** `Dockerfile`(distroless static, 세 바이너리, `USER 65532:65532`), `.dockerignore`, `deploy/base`(namespace · redis · gateway · worker · mock-a/b/c) + `deploy/overlays/local`(BACKENDS ConfigMap, 모의 서버 지연 a 200 · b 300 · c 400ms), `scripts/deploy-local.sh`. OrbStack 내장 k8s(v1.36.5) 를 켜고 배포해 둠.
- **메인 리뷰에서 바로잡은 것:** 오버레이가 env 를 위치(인덱스)로 덮어써서 base 순서가 바뀌면 다른 값을 조용히 덮어쓸 수 있었음 → 이름으로 병합하는 strategic merge 패치로.
- **확인된 사실:** OrbStack 은 `docker build` 이미지를 레지스트리 없이 바로 씀(`already present on machine`). LoadBalancer 가 `localhost:18000` 으로 열림. `runAsNonRoot` 는 이름 `USER` 를 검증하지 못해 숫자 ID 필요.
- **검증 결과(메인 재실행):** 파드 8개 Ready · 재시작 0. 순차 10 · 동시 60 요청 전부 200, 전부 mock-a — 워커 2 × 4 = 동시 8 이라 mock-a 슬롯 16 이 차지 않음(ADR-016 대로, 넘침은 2단계 워커 확장에서). gateway 파드 삭제 중 30개 전부 200, 처리 중 worker 파드 삭제 중 40개 전부 200(종료 뒤 consumers 10 · pending 0 · lag 0). Redis `maxmemory` 134217728. 이미지 52.7MB, 파드 메모리 2~8MiB(`docker stats`, Metrics API 없음).
- **남은 것:** 빌드 캐시 1.89GB(다른 프로젝트 몫과 섞여 정리 안 함).
- **다음 할 일:** V1 클러스터 시나리오 검증(장애 주입 · 폴백 · 회로 · 수용 제어를 k8s 에서) → 1단계 마감.

## 2026-12-16 — T7 프로세스 안 끝-끝 테스트
- **한 일:** `internal/e2e/e2e_test.go` — gateway 1 + worker 2 + 실제 mockllm 핸들러 3(httptest) + 진짜 Redis 를 한 프로세스에서 조립. 부품 버그 없음.
- **시나리오와 결과(메인 재실행 `-race -count=3`, 매번 통과):**
  1. 계층 우선: 하나씩 20개 → 전부 200, 전부 mock-a, `model` 공개 이름, 계층 2 호출 0.
  2. 넘침: mock-a 한도 2 · 지연 200ms · 동시 16 → 전부 200, a·b·c 로 나뉨(T7 실행 a4/b6/c6).
  3. 장애 주입: mock-a `fail_rate=1` → 전부 200(폴백), `breaker_opened_total{mock-a}` ≥ 1, 열린 동안 mock-a 호출 수 그대로.
  4. 회복: fault 해제 → `BREAKER_OPEN` 뒤 다시 mock-a.
  5. 수용 제어: 모든 mock 붙잡음 + `MAX_QUEUE=5` · 동시 30 → 429 18~19 · 200 11~12, 그 밖의 코드 0.
  6. 워커 죽음: 작업을 쥔 워커를 XPENDING 으로 찾아 죽임 → 남은 워커가 회수(`reclaimed_total`=1), 클라이언트 200.
- **명세와 다른 점(메인 승인):** 회로가 열린 동안의 검사가 흔들리지 않게 `BREAKER_OPEN` 800ms, 시나리오 3·4 를 한 테스트로.
- **검증 결과:** `go vet ./...` · `gofmt` 깨끗, 전체 `go test -race ./...` 통과(e2e 1회 약 19s).
- **다음 할 일:** T8 컨테이너 · k8s 배포 — 그 전에 OrbStack k8s 를 켜도 되는지 사용자 확인.

## 2026-12-16 — T5 · T6 병렬 구현
- **한 일:** T5 `internal/backend` · `internal/worker` · `cmd/worker`(처리 루프 · 폴백 · 회로 차단 연동 · 회수 · 우아한 종료), T6 `internal/gateway` · `cmd/gateway`(OpenAI 호환 입구 · 수용 제어 · 대기 · 종료 순서). 기존 패키지 API 부족 없음.
- **메인 리뷰에서 바로잡은 것:** 게이트웨이 종료 최대 시간(5 + 65 = 70초)이 grace 70초와 같아 SIGKILL 과 겹칠 수 있음 → 설계·T8 명세의 grace 를 75초로. 로컬 실행 때 `POD_NAME` 기본값(기기 이름)이 로그에 남으니 지정하도록 문서화.
- **확인된 동작(설계 반영):** 이미 `XREADGROUP BLOCK` 에 들어간 고루틴은 슬롯이 차도 작업을 가져감 → 파드당 최대 `WORKER_CONCURRENCY` 개가 pending 에서 대기 가능(ADR-016 관계에서 무해, 2단계에서 측정). 모든 회로가 열리면 바로 읽어 즉시 502. 빈 오류 본문은 게이트웨이가 OpenAI 형식으로 채움.
- **검증 결과(메인 재실행, 진짜 Redis 7):** `go vet ./...` · `gofmt` 깨끗, `go mod tidy` 변화 없음, `go test -race ./...` 전부 ok(worker 28.8s, gateway 16.6s). **세 바이너리 끝-끝 연기 시험:** mockllm(18101) + worker + gateway(18000) → 요청 1개 200(`X-LLMGW-Backend: mock-a`, `model` 공개 이름으로 바뀜), 동시 20개 전부 200, SIGTERM 으로 셋 다 정상 종료, 로그 ERROR 0건.
- **다음 할 일:** T7 프로세스 안 끝-끝 테스트.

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
