#!/usr/bin/env python3
"""§15.5 판정 쿼리 실행기. 사용: verdict.py <prom_url> <run_dir> <cores>
run_dir 에서 meta.json · summary.json · workers.json 을 읽어 verdict.json 을 쓴다. 표준 라이브러리만 쓴다."""
import json, os, re, sys, urllib.parse, urllib.request

prom, run_dir, cores = sys.argv[1], sys.argv[2], sys.argv[3]
here = os.path.dirname(os.path.abspath(__file__))
meta = json.load(open(f"{run_dir}/meta.json"))
summ = json.load(open(f"{run_dir}/summary.json"))
workers = json.load(open(f"{run_dir}/workers.json")) if os.path.exists(f"{run_dir}/workers.json") else []
t0 = meta["k6_start_epoch"]
stages = summ["stages"]
total = summ["planned_duration_s"]
scen = meta["scenario"]
queries = {}
for line in open(f"{here}/verdict.promql"):
    line = line.strip()
    if line and not line.startswith("#"):
        k, v = line.split(": ", 1)
        queries[k] = v

def q(name, start_off, end_off):
    """구간 [t0+start_off, t0+end_off] 에 대해 쿼리 하나. 값이 없으면 None."""
    d = max(int(end_off - start_off), 5)
    expr = queries[name].replace("{D}", str(d)).replace("{TID}", meta["run_id"]).replace("{CORES}", cores)
    url = prom + "/api/v1/query?" + urllib.parse.urlencode({"query": expr, "time": t0 + end_off})
    with urllib.request.urlopen(url, timeout=30) as r:
        res = json.load(r)["data"]["result"]
    if not res:
        return None
    x = float(res[0]["value"][1])
    return None if x != x else x  # NaN → None

def run(names, s, e):
    return {n: q(n, s, e) for n in names}

def ok(v, f):
    return None if v is None else bool(f(v))

out = {"run_id": meta["run_id"], "config": meta["config"], "scenario": scen, "criteria": {}}
crit = out["criteria"]

# 기준 0: 전 구간 (끝에서 10s 더 본다 — 스크랩 지연)
r0 = run(["c0_dropped", "c0_node_cpu_sustained"], 0, total + 10)
crit["0"] = {
    "what": "전제: k6 dropped_iterations 0, 노드 CPU 85% 초과가 30s 이상 이어지지 않음",
    "values": {**r0, "k6_summary_dropped": summ["dropped_iterations"]},
    "pass": bool((r0["c0_dropped"] or 0) < 0.5 and summ["dropped_iterations"] == 0 and (r0["c0_node_cpu_sustained"] or 0) <= 0.85),
}

def crit1(s, e):
    r = run(["c1_5xx_ratio", "c1_429_count", "c1_p95_200", "c1_p99_200", "c1_requests"], s, e)
    r["pass"] = bool((r["c1_5xx_ratio"] or 0) < 0.001 and (r["c1_429_count"] or 0) < 0.5
                     and r["c1_p95_200"] is not None and r["c1_p95_200"] <= 4 and r["c1_p99_200"] <= 6)
    return {"window_s": [s, e], **r}

# 기준 1: 천장 아래(≤20 rps) 단계, 단계 시작 60s 뒤부터(단계가 120s 미만이면 단계 전체)
w1 = [(st["name"], st["start_s"] + (60 if st["end_s"] - st["start_s"] >= 120 else 0), st["end_s"]) for st in stages if st["rps"] <= 20]
crit["1"] = {"what": "≤20 rps: 5xx<0.1%, 429 0, 수용 p95≤4s p99≤6s (단계 시작 60s 뒤부터)",
             "windows": {n: crit1(s, e) for n, s, e in w1}}
crit["1"]["pass"] = all(w["pass"] for w in crit["1"]["windows"].values()) if w1 else None

if scen == "L3":
    r = run(["c1_5xx_ratio", "c2_p95_429", "c1_p95_200", "c1_429_ratio"], 0, total)
    crit["2"] = {"what": "천장 위: 5xx<0.1%, 429 p95≤100ms, 수용 p95≤6s", "window_s": [0, total], "values": r,
                 "pass": bool((r["c1_5xx_ratio"] or 0) < 0.001 and r["c2_p95_429"] is not None and r["c2_p95_429"] <= 0.1
                              and r["c1_p95_200"] is not None and r["c1_p95_200"] <= 6)}

if scen == "L2":
    sp = next(st for st in stages if st["name"] == "spike20")
    ready = sorted(w["ready_epoch"] - t0 - sp["start_s"] for w in workers if w.get("ready_epoch") and w["ready_epoch"] > t0 + sp["start_s"])
    first60 = run(["c1_429_ratio"], sp["start_s"], sp["start_s"] + 60)
    after = run(["c1_5xx_ratio"], sp["start_s"] + 60, total)
    down = next(st for st in stages if st["name"] == "after3")
    down_r = run(["c1_5xx_ratio", "c1_requests_200"], down["start_s"], down["end_s"])
    crit["3"] = {"what": "확장 반응: 급증→첫 새 워커 Ready ≤45s, 첫 60s 429 ≤5%, 축소 구간 5xx 0",
                 "first_new_worker_ready_s": ready[0] if ready else None,
                 "spike_first60s_429_ratio": first60["c1_429_ratio"], "after_spike_values": after, "scale_down_values": down_r,
                 "pass": bool(ready and ready[0] <= 45 and (first60["c1_429_ratio"] or 0) <= 0.05 and (down_r["c1_5xx_ratio"] or 0) == 0)}

# 교차 확인: k6 가 보낸 건수(Prometheus 의 k6_http_reqs_total) 와 게이트웨이가 센 건수(누적, 런마다 0 에서 시작)의 차이 2% 이내
rx = run(["x_k6_reqs", "x_gw_reqs"], 0, total + 10)
diff = None if not rx["x_k6_reqs"] or rx["x_gw_reqs"] is None else abs(rx["x_k6_reqs"] - rx["x_gw_reqs"]) / rx["x_k6_reqs"]
out["crosscheck"] = {"what": "k6 건수 vs 게이트웨이 llmgw_gateway_requests_total (차이 ≤2%)", **rx,
                     "k6_summary_http_reqs": summ["http_reqs"], "diff_ratio": diff, "pass": None if diff is None else diff <= 0.02}

# 기준 4: 비교용 원값 (판정은 런 사이 비교라 여기서는 합격/불합격을 내지 않는다)
r4 = run(["c4_pod_seconds", "c4_worker_cpu_cores_avg", "c4_worker_cpu_cores_max", "c4_queue_max", "c1_requests_200"], 0, total)
r4["k6_200_count"] = summ["responses"]["200"]
r4["throughput_200_rps"] = summ["responses"]["200"] / total
crit["4"] = {"what": "비교용 원값(런 사이 비교는 V3 에서): 처리량 · pod-seconds · 워커 CPU · 큐 최대", "values": r4, "pass": None}

if scen == "L5":
    e = total
    r5 = run(["c5_workers_max", "c5_workers_min"], e - 900, e)
    crit["5"] = {"what": "안정: 마지막 15분 워커 수 최대−최소 ≤2(±1)", "window_s": [e - 900, e], "values": r5,
                 "pass": ok(None if r5["c5_workers_max"] is None else r5["c5_workers_max"] - r5["c5_workers_min"], lambda x: x <= 2)}

r6 = run(["c6_gateway_cpu_max", "c6_pool_timeouts"], 0, total + 10)
crit["6"] = {"what": "게이트웨이 CPU < 0.25 코어(한도 500m 의 50%), Redis 풀 timeouts 0", "values": r6,
             "pass": bool(r6["c6_gateway_cpu_max"] is not None and r6["c6_gateway_cpu_max"] < 0.25 and (r6["c6_pool_timeouts"] or 0) < 0.5)}

json.dump(out, open(f"{run_dir}/verdict.json", "w"), indent=2, ensure_ascii=False)
print(json.dumps({**{k: v["pass"] for k, v in crit.items()}, "crosscheck": out["crosscheck"]["pass"]}))
