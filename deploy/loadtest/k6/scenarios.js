// k6 시나리오 (ADR-023 · 024, architecture §15.5). SCENARIO 환경변수 하나로 단계를 고른다.
//   SMOKE(연습, 2 rps 1분) · L1 계단 · L2 급증 · L3 천장 위 · L4 장애 중 부하 · L5 오래 버티기 · STREAM(SSE 스트리밍)
//   MIX(지표 기반 분배 비교, ADR-060 · 064: 짧은 · 긴 스트림을 70 : 30 으로 4 rps 300초)
// 열린 모델(constant-arrival-rate)만 쓴다. 단계마다 시나리오 하나(startTime 으로 이어 붙임), 태그 stage.
// 판정은 §15.5 PromQL 이 한다 — 여기에는 thresholds 를 두지 않는다. 끝 요약은 handleSummary 가 JSON 한 줄로 찍는다.
import http from 'k6/http';
import exec from 'k6/execution';
import { Counter, Trend } from 'k6/metrics';

const TARGET = __ENV.TARGET || 'http://gateway.llm-gateway.svc:18000';
const MODEL = __ENV.MODEL_NAME || 'llmgw-default';
const SCENARIO = __ENV.SCENARIO || 'SMOKE';
const TESTID = __ENV.TESTID || 'manual';
const MOCK_A = __ENV.MOCK_A || 'http://mock-a:8000';
const MAX_RESP_S = 8; // 정상 구성의 최대 응답 시간 — 미리 만드는 VU 수(§15.5)
// 느린 구성(워커 1~2)에서는 수용된 요청이 큐에서 20초 넘게 기다린다. VU 가 모자라면 k6 가 요청을
// 보내지 못해(dropped) 런이 무효가 되므로(V3), 상한은 k6 요청 시간 초과(30s) 기준으로 잡고 필요할 때만 늘린다.
const HTTP_TIMEOUT_S = 30;

// [이름, 도착률 rps, 길이 초]. 앞 단계가 끝나면 다음 단계가 시작한다.
const PLANS = {
  SMOKE: [['smoke_2rps', 2, 60]],
  L1: [['r2', 2, 180], ['r6', 6, 180], ['r12', 12, 180], ['r18', 18, 180], ['r24', 24, 180]],
  L2: [['base3', 3, 120], ['spike20', 20, 300], ['after3', 3, 360]],
  L3: [['over40', 40, 180]],
  L4: [['fault12', 12, 360]],
  L5: [['hold15', 15, 1200]],
  // 스트림: 부하 구성의 모의 서버는 첫 조각까지 200ms(+지터) 뒤 토큰마다 10ms 라 스트림 하나가
  // 약 0.7 ~ 2.8s(64 · 128 · 256 토큰 + 프롬프트 되풀이 4단어). 응답 시간이 비스트리밍과 같은 8s 안이라
  // VU 수식(rate × 8s × 1.5)을 그대로 쓴다. 도착률은 L1 의 중간 단계와 같은 6 · 12 로 비교한다.
  STREAM: [['s6', 6, 120], ['s12', 12, 120]],
  // MIX: 도착률 4 rps 고정(워커 앞 큐가 밀리지 않게, ADR-064). 앞 MIX_WARMUP_S 초는 요약에서 뺀다.
  MIX: [['mix', 4, 300]],
};
const plan = PLANS[SCENARIO];
if (!plan) throw new Error(`unknown SCENARIO ${SCENARIO} (SMOKE, L1..L5, STREAM, MIX)`);

const scenarios = {};
const stages = [];
let offset = 0;
for (const [name, rate, dur] of plan) {
  const vus = Math.ceil(rate * MAX_RESP_S * 1.5);
  const maxVUs = Math.ceil(rate * HTTP_TIMEOUT_S * 1.2);
  scenarios[name] = {
    executor: 'constant-arrival-rate',
    exec: SCENARIO === 'STREAM' ? 'stream' : SCENARIO === 'MIX' ? 'mix' : 'chat',
    rate, timeUnit: '1s', duration: `${dur}s`, startTime: `${offset}s`,
    preAllocatedVUs: vus, maxVUs,
    tags: { stage: name },
  };
  stages.push({ name, rps: rate, start_s: offset, end_s: offset + dur });
  offset += dur;
}
const totalS = offset;

if (SCENARIO === 'L4') {
  // mock-a 에 시간에 맞춰 장애 주입 · 해제(2분째 fail_rate 1, 4분째 0)
  for (const [name, at, rate] of [['fault_on', 120, 1], ['fault_off', 240, 0]]) {
    scenarios[name] = {
      executor: 'per-vu-iterations', exec: 'fault', vus: 1, iterations: 1, maxDuration: '30s',
      startTime: `${at}s`, env: { FAIL_RATE: String(rate) }, tags: { stage: name },
    };
  }
}

export const options = {
  scenarios,
  // testid 는 모든 지표의 라벨이 된다(Prometheus remote write). 대시보드 변수와 같은 이름.
  tags: { testid: TESTID },
  summaryTrendStats: ['min', 'med', 'p(95)', 'p(99)', 'max'],
};

const c200 = new Counter('llmgw_resp_200');
const c429 = new Counter('llmgw_resp_429');
const c5xx = new Counter('llmgw_resp_5xx');
const cOther = new Counter('llmgw_resp_other'); // 그 밖의 4xx · 연결 오류(status 0)
const lat200 = new Trend('llmgw_latency_200', true);
const faultFail = new Counter('llmgw_fault_call_failed');
// 스트림 판정(ADR-051): TTFT 는 http_req_waiting(요청을 다 보낸 뒤 첫 바이트까지), 전송 구간은 http_req_receiving.
const sOK = new Counter('llmgw_stream_ok');           // 200 이고 [DONE] 으로 끝남
const sNoDone = new Counter('llmgw_stream_no_done');  // 200 인데 [DONE] 없음(오류 줄로 닫힘 · 끊김)
const sFail = new Counter('llmgw_stream_fail');       // 200 이 아님
const sLines = new Trend('llmgw_stream_data_lines');
const sTTFT = new Trend('llmgw_stream_ttft', true);
const sRecv = new Trend('llmgw_stream_receiving', true);

const TOKENS = [64, 128, 256];
const WORD = 'lorem ';
// 프롬프트는 max_tokens 이상 단어 — 모의 서버는 사용자 메시지를 되풀이하고 완성 토큰 = min(단어 수, max_tokens)(§15.3)
const PROMPTS = TOKENS.map((t) => WORD.repeat(t + 8).trim());

// MIX: 요청 i 가 i % 10 < 3 이면 긴 요청(30%), 아니면 짧은 요청(70%) — 결정적. 프롬프트는 종류마다 고정.
// 모의 서버의 완성 토큰 = min(프롬프트 단어 수, max_tokens)이라 프롬프트는 max_tokens 이상 단어로 만든다.
const MIX_WARMUP_S = 30;
const MIX_SHORT = { max: 32, prompt: WORD.repeat(40).trim() };
const MIX_LONG = { max: 512, prompt: WORD.repeat(520).trim() };
const mTTFT = { short: new Trend('llmgw_mix_ttft_short', true), long: new Trend('llmgw_mix_ttft_long', true) };
const mCount = { short: new Counter('llmgw_mix_count_short'), long: new Counter('llmgw_mix_count_long') };
const mFail = new Counter('llmgw_mix_fail');

export function setup() {
  console.log(`LLMGW_START ${Date.now()} scenario=${SCENARIO} testid=${TESTID}`);
}

export function chat() {
  const i = exec.scenario.iterationInTest % TOKENS.length;
  const body = JSON.stringify({
    model: MODEL,
    max_tokens: TOKENS[i],
    messages: [{ role: 'user', content: PROMPTS[i] }],
  });
  const res = http.post(`${TARGET}/v1/chat/completions`, body, {
    headers: { 'Content-Type': 'application/json' },
    timeout: `${HTTP_TIMEOUT_S}s`,
  });
  if (res.status === 200) { c200.add(1); lat200.add(res.timings.duration); }
  else if (res.status === 429) c429.add(1);
  else if (res.status >= 500) c5xx.add(1);
  else cOther.add(1);
}

export function stream() {
  const i = exec.scenario.iterationInTest % TOKENS.length;
  const body = JSON.stringify({
    model: MODEL,
    stream: true,
    max_tokens: TOKENS[i],
    messages: [{ role: 'user', content: PROMPTS[i] }],
  });
  // k6 는 본문을 끝까지 받은 뒤 돌려준다. waiting = TTFT, receiving = 첫 바이트 이후 전송 시간.
  const res = http.post(`${TARGET}/v1/chat/completions`, body, {
    headers: { 'Content-Type': 'application/json' },
    timeout: `${HTTP_TIMEOUT_S}s`,
  });
  if (res.status !== 200) {
    sFail.add(1);
    if (res.status === 429) c429.add(1); else if (res.status >= 500) c5xx.add(1); else cOther.add(1);
    return;
  }
  c200.add(1);
  const text = typeof res.body === 'string' ? res.body : '';
  let lines = 0;
  for (const l of text.split('\n')) if (l.startsWith('data: ')) lines++;
  sLines.add(lines);
  sTTFT.add(res.timings.waiting);
  sRecv.add(res.timings.receiving);
  if (text.includes('data: [DONE]')) sOK.add(1); else sNoDone.add(1);
}

export function mix() {
  const kind = exec.scenario.iterationInTest % 10 < 3 ? 'long' : 'short';
  const spec = kind === 'long' ? MIX_LONG : MIX_SHORT;
  const body = JSON.stringify({
    model: MODEL,
    stream: true,
    max_tokens: spec.max,
    messages: [{ role: 'user', content: spec.prompt }],
  });
  const res = http.post(`${TARGET}/v1/chat/completions`, body, {
    headers: { 'Content-Type': 'application/json' },
    timeout: `${HTTP_TIMEOUT_S}s`,
    tags: { kind },
  });
  // 앞 30초는 판정에서 뺀다(워밍업): 응답 수 · 요약 지표에 넣지 않는다.
  const warm = exec.instance.currentTestRunDuration < MIX_WARMUP_S * 1000;
  if (res.status !== 200) {
    if (!warm) mFail.add(1);
    if (res.status === 429) c429.add(1); else if (res.status >= 500) c5xx.add(1); else cOther.add(1);
    return;
  }
  c200.add(1);
  if (warm) return;
  mCount[kind].add(1);
  mTTFT[kind].add(res.timings.waiting);
}

export function fault() {
  const res = http.put(`${MOCK_A}/admin/fault`, JSON.stringify({ fail_rate: Number(__ENV.FAIL_RATE) }), {
    headers: { 'Content-Type': 'application/json' },
    timeout: '10s',
  });
  console.log(`LLMGW_FAULT fail_rate=${__ENV.FAIL_RATE} status=${res.status} at=${Date.now()}`);
  if (res.status !== 200) faultFail.add(1);
}

export function handleSummary(data) {
  const m = data.metrics;
  const v = (name, key) => (m[name] && m[name].values && m[name].values[key] !== undefined ? m[name].values[key] : 0);
  const out = {
    scenario: SCENARIO,
    testid: TESTID,
    end_epoch_ms: Date.now(),
    planned_duration_s: totalS,
    stages,
    responses: {
      '200': v('llmgw_resp_200', 'count'),
      '429': v('llmgw_resp_429', 'count'),
      '5xx': v('llmgw_resp_5xx', 'count'),
      other: v('llmgw_resp_other', 'count'),
    },
    http_reqs: v('http_reqs', 'count'),
    dropped_iterations: v('dropped_iterations', 'count'),
    latency_200_ms: { p50: v('llmgw_latency_200', 'med'), p95: v('llmgw_latency_200', 'p(95)'), p99: v('llmgw_latency_200', 'p(99)'), max: v('llmgw_latency_200', 'max') },
    latency_all_ms: { p50: v('http_req_duration', 'med'), p95: v('http_req_duration', 'p(95)'), p99: v('http_req_duration', 'p(99)'), max: v('http_req_duration', 'max') },
    stream: SCENARIO === 'STREAM' ? {
      ok: v('llmgw_stream_ok', 'count'),
      no_done: v('llmgw_stream_no_done', 'count'),
      fail: v('llmgw_stream_fail', 'count'),
      ttft_ms: { p50: v('llmgw_stream_ttft', 'med'), p95: v('llmgw_stream_ttft', 'p(95)'), max: v('llmgw_stream_ttft', 'max') },
      receiving_ms: { p50: v('llmgw_stream_receiving', 'med'), p95: v('llmgw_stream_receiving', 'p(95)') },
      data_lines: { p50: v('llmgw_stream_data_lines', 'med'), min: v('llmgw_stream_data_lines', 'min') },
    } : undefined,
    mix: SCENARIO === 'MIX' ? {
      warmup_s: MIX_WARMUP_S,
      fail: v('llmgw_mix_fail', 'count'),
      short: { count: v('llmgw_mix_count_short', 'count'), ttft_ms: { p50: v('llmgw_mix_ttft_short', 'med'), p95: v('llmgw_mix_ttft_short', 'p(95)'), max: v('llmgw_mix_ttft_short', 'max') } },
      long: { count: v('llmgw_mix_count_long', 'count'), ttft_ms: { p50: v('llmgw_mix_ttft_long', 'med'), p95: v('llmgw_mix_ttft_long', 'p(95)'), max: v('llmgw_mix_ttft_long', 'max') } },
    } : undefined,
    fault_call_failed: v('llmgw_fault_call_failed', 'count'),
  };
  return { stdout: `LLMGW_SUMMARY ${JSON.stringify(out)}\n` };
}
