# llm-gateway

여러 LLM 서비스 앞에서 요청을 줄 세우고(Redis Stream 큐), 나눠 보내고, 막히면 폴백하고, 대기 큐 길이에 따라 워커가 자동으로 늘어나는 게이트웨이입니다. Go(`net/http`)로 만들었고 OrbStack 내장 k8s 단일 노드에서 돕니다. 백엔드는 진짜 vLLM 1대와 vLLM 을 흉내 낸 모의 서버 3대입니다.

CI 상태: [GitHub Actions](https://github.com/valorjj/llm-gateway/actions)

## 핵심 결과

같은 부하(모의 백엔드, 5xx 는 모든 런 0)에서 워커 확장 방식만 바꿔 쟀습니다.

- **큐 길이로 늘리는 KEDA 의 처리량은 워커 고정 2 의 3.2배, CPU 기준 HPA 의 5.8배**입니다(L1 계단 부하).
- **CPU 기준 HPA 는 한 번도 늘지 않았습니다.** 워커 CPU 는 최대 0.004 코어(요청 50m 의 8%)인데 대기는 상한 50 까지 찼습니다. 요청 시간 대부분이 백엔드 응답을 기다리는 시간이라 CPU 가 신호가 되지 못합니다.
- **KEDA 는 워커 고정 12 처리량의 96% 를 pod-seconds 48% 로** 냈습니다(L2 급증 부하).

## 구성

```mermaid
flowchart LR
  C[클라이언트] -->|POST /v1/chat/completions| G[gateway ×2<br/>수용 제어 · 큐 넣기]
  G <--> R[(Redis<br/>Stream 큐 · 전역 슬롯 · 회로 차단)]
  W[worker<br/>KEDA 가 1~12개로 조절] <--> R
  W -->|계층 1| V[진짜 vLLM<br/>모델 서버 PC]
  W -->|계층 2| M[모의 서버 3대]

  dev[Mac 한 대<br/>git push] --> CI{{GitHub Actions<br/>테스트 · 이미지}}
  CI --> GHCR[(GHCR<br/>amd64 · arm64)]
  CI -->|이미지 태그 커밋| git[gitops 오버레이]
  Argo[Argo CD] -->|감시 · 동기화| git
  Argo -->|apply| K[k8s 네임스페이스]
  K -->|이미지 받기| GHCR
```

게이트웨이는 요청을 큐에 넣고 응답만 기다립니다(상태 없음). 워커는 백엔드에 빈 슬롯이 있을 때만 큐에서 꺼내 호출하고, 결과를 게이트웨이에 돌려줍니다. 자세한 흐름은 [architecture §1 · §2](docs/architecture.md), 배포 흐름은 [§16](docs/architecture.md)에 있습니다.

## 부하 결과

모의 백엔드(슬롯 48), 워커는 파드당 동시 4. 부하는 k6 도착률 고정입니다. L1 은 2 → 24 rps 계단 15분, L2 는 3 → 20 → 3 rps 급증입니다. 숫자는 [architecture §13](docs/architecture.md) 과 같습니다.

| 구성 | 부하 | 200 | 429 | 처리량 | 수용 p95 | 워커 최대 | pod-seconds |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 워커 고정 2 | L1 계단 2→24 rps, 15분 | 3,468 | 7,697 | 3.9 rps | 15.2s | 2 | 1,800 |
| CPU HPA (70%) | L1 | 1,920 | 9,227 | 2.1 rps | 27.7s | **1** | 900 |
| KEDA (스트림 길이) | L1 | 11,062 | 100 | 12.3 rps | 4.2s | 12 | 5,905 |
| KEDA | L2 급증 3→20→3 rps | 7,174 | 268 | 9.2 rps | 4.5s | 12 | 4,540 |
| 워커 고정 12 | L2 | 7,443 | 0 | 9.5 rps | 3.0s | 12 | 9,360 |

**L1 처리량 (rps)**

```mermaid
xychart-beta
  title "L1 계단 부하: 처리량"
  x-axis ["고정 2", "CPU HPA", "KEDA"]
  y-axis "rps" 0 --> 14
  bar [3.9, 2.1, 12.3]
```

**L2 급증: 처리량 (rps)**

```mermaid
xychart-beta
  title "L2 급증 부하: 처리량"
  x-axis ["KEDA", "고정 12"]
  y-axis "rps" 0 --> 12
  bar [9.2, 9.5]
```

**L2 급증: pod-seconds (적을수록 자원을 덜 씀)**

```mermaid
xychart-beta
  title "L2 급증 부하: pod-seconds"
  x-axis ["KEDA", "고정 12"]
  y-axis "pod-seconds" 0 --> 10000
  bar [4540, 9360]
```

L2 의 고정 2 · CPU HPA 런은 k6 가 요청을 다 보내지 못해(dropped) 무효라 그래프에 넣지 않았습니다. 측정 도구 문제이고 방향은 L1 과 같습니다([ADR-030](docs/decisions.md)). 급증 뒤 첫 새 워커는 15초에 Ready 가 되고 12개까지 약 60초 걸렸습니다.

## 설계 판단

1. **큐 길이로 늘린다.** 요청 시간 대부분이 백엔드 응답 대기라 워커 CPU 는 낮게 유지됩니다. 그래서 스케일 기준은 스트림 길이(대기 + 처리 중)이고, 워커 최대 12는 `슬롯 총합 48 ÷ 파드당 동시성 4` 입니다. Redis 의 `lag` 는 부하 중 거의 늘 빈 값이라 쓰지 않았습니다. [architecture §13](docs/architecture.md) · [ADR-016](docs/decisions.md) · [ADR-029](docs/decisions.md)
2. **백엔드 한도는 Redis 전역 슬롯.** 워커가 몇 개로 늘어도 백엔드로 나가는 동시 요청은 슬롯 총합을 넘지 않습니다. 슬롯은 만료가 있는 임대라 워커가 죽어도 새지 않습니다. [ADR-008](docs/decisions.md)
3. **우선순위 폴백 + Redis 공유 회로 차단.** 진짜 vLLM(계층 1)이 막히거나 실패하면 모의 서버(계층 2)로 넘기고, 연속 실패한 백엔드는 잠시 제외합니다. 차단 상태를 Redis 에 두어 모든 워커가 같이 판단합니다. [ADR-009](docs/decisions.md)
4. **CI 가 이미지 태그를 git 에 커밋하는 GitOps.** 테스트를 통과한 커밋의 이미지를 GHCR 에 올리고, CI 가 배포 오버레이의 태그를 커밋 SHA 로 바꿉니다. git 이 "지금 무엇이 배포돼 있나" 의 기준이 되고 되돌리기는 `git revert` 하나입니다. [ADR-032](docs/decisions.md)
5. **측정을 멈춘 판단.** 핵심 주장은 L1 · L2 로 숫자가 나왔고, 남은 측정은 결론을 바꾸지 않으면서 런마다 20~40분이 들어 멈췄습니다. 하지 않은 측정은 한계에 적었습니다. [ADR-030](docs/decisions.md)

## 실행 방법

준비물: OrbStack(내장 k8s 켜기), Docker, Go 1.27.

```bash
scripts/deploy-local.sh local
```

모의 서버만으로 앱을 띄웁니다. 게이트웨이는 `localhost:18000` 으로 열립니다(롤아웃 직후 몇 초는 연결이 안 될 수 있습니다).

```bash
curl -s -X POST localhost:18000/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"llmgw-default","messages":[{"role":"user","content":"안녕"}]}'
```

GitOps 로 띄우려면(Argo CD 가 저장소 `main` 의 gitops 오버레이를 동기화):

```bash
scripts/argocd.sh up     # 설치 → 준비 대기 → Application 적용
scripts/argocd.sh ui     # 18443 port-forward, 확인할 때만
scripts/argocd.sh down   # 앱 · Argo CD 모두 삭제
```

Argo CD 가 켜져 있으면 `selfHeal` 이 `deploy-local.sh` 의 변경을 되돌리므로 둘을 같이 쓰지 않습니다. 부하 측정 때는 `argocd.sh down` 뒤에 `deploy-local.sh` 를 씁니다.

부하 측정은 `scripts/loadtest.sh <구성> <시나리오>` 입니다. 선행 조건과 판정 기준은 [architecture §15.5](docs/architecture.md) 에 있습니다.

테스트:

```bash
go test -race ./...
scripts/test-redis.sh up   # Redis 가 필요한 테스트용. 이어서 TEST_REDIS_ADDR=localhost:16379 go test -race ./...
scripts/test-redis.sh down
```

## Argo CD 화면

![Argo CD](docs/images/argocd.png)

Argo CD 가 저장소의 gitops 오버레이를 `Synced` · `Healthy` 로 동기화한 모습입니다.

## 한계

- 급증 첫 60초 동안 429 가 21% 나왔습니다(KEDA, L2). 확장 정책(15초마다 최대 4개)으로 1 → 12 에 약 45~60초 걸리기 때문으로 보고(추정), 확장 정책을 조정하는 실험은 하지 않았습니다.
- 단일 노드(OrbStack 내장 k8s)라 노드 장애나 멀티 노드 스케줄링은 다루지 않습니다.
- 진짜 vLLM 은 연결 확인만 했고, 부하는 모의 백엔드로 쟀습니다.

나머지 한계는 [architecture §14](docs/architecture.md) 에 있습니다.

## 문서

- [계획](docs/plan.md)
- [아키텍처](docs/architecture.md)
- [결정 기록(ADR)](docs/decisions.md)
- [진행 기록](docs/progress.md)
- [서브 세션 이력](docs/sessions/README.md)
