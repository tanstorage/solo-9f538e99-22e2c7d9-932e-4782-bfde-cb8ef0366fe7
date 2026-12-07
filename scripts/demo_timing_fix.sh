#!/usr/bin/env bash
# 时序修复现场演示（对着已启动的验收 API，默认 http://localhost:8000）：
#
#   粗轮询 poll_interval_s=2.0、D=2s、W=12s、请求 TTL=2s；
#   受理后约 3.6s（完整 D 窗已在两轮之间成立）把 A/B 两路样例端同时暂停（断流），
#   然后等待验收返回。修复后的引擎会在纪元内回溯命中那个已成立的历史窗，
#   返回 PASS_SHARED_MASTER 并给出 judgment_window；修复前的尾窗轮询会等到
#   W 超时（见 docs/timing-ab-baseline.txt 的 T2 复现）。
#
# 全程只使用 /docs 页面背后的同一组 HTTP 接口（含 /api/demo/{A,B} 控制代理）。
# 用法：bash scripts/demo_timing_fix.sh [API_BASE]
set -uo pipefail

BASE="${1:-http://localhost:8000}"
C="curl -sS -H Content-Type:application/json"
REPORT="${TIMING_DEMO_REPORT:-/tmp/ptp-fix-demo-report.json}"

echo "== 目标 API：$BASE =="
$C "$BASE/health" | python3 -c "import json,sys; d=json.load(sys.stdin); print('health:', d['status'], 'receivers:', {k: v['thread_alive'] for k,v in d['udp_receivers'].items()})"

echo "== 复位：两路 running + 共用主钟 ..."
$C -X POST "$BASE/api/demo/A/grandmaster" -d '{"identity":"00:11:22:33:44:55:66:01"}' >/dev/null
$C -X POST "$BASE/api/demo/B/grandmaster" -d '{"identity":"00:11:22:33:44:55:66:01"}' >/dev/null
$C -X POST "$BASE/api/demo/A/mode" -d '{"mode":"running"}' >/dev/null
$C -X POST "$BASE/api/demo/B/mode" -d '{"mode":"running"}' >/dev/null
sleep 2.5

echo "== 发起 fresh 验收（D=2 W=12 poll=2.0 validity=2.0），后台等待 ..."
$C -X POST "$BASE/api/acceptance" \
  -d '{"stable_duration_s":2.0,"wait_timeout_s":12.0,"mode":"fresh","validity_s":2.0,"poll_interval_s":2.0}' \
  > "$REPORT" &
APID=$!

echo "== 等待完整 D 窗在轮询间隙形成（3.6s），随后暂停两路模拟断流 ..."
sleep 3.6
$C -X POST "$BASE/api/demo/A/pause" -d '{"paused":true}' >/dev/null && echo "[$(date -u +%H:%M:%S)] 链路 A 已暂停（断流）"
$C -X POST "$BASE/api/demo/B/pause" -d '{"paused":true}' >/dev/null && echo "[$(date -u +%H:%M:%S)] 链路 B 已暂停（断流）"

wait "$APID" || true
echo "== 验收报告摘要（完整 JSON：$REPORT）=="
python3 - "$REPORT" <<'PY'
import json, sys
r = json.load(open(sys.argv[1], encoding="utf-8"))
jw = r.get("judgment_window") or {}
print("status          :", r.get("status"),
      "| shared:", r.get("shared_grandmaster"),
      "| source:", r.get("evidence_source"),
      "| elapsed_s:", r.get("elapsed_s"))
keys = ("window_start_wall", "window_end_wall", "window_duration_s",
        "window_start_elapsed_since_accept_s", "window_end_elapsed_since_accept_s",
        "candidates_evaluated", "candidate_index")
print("judgment_window :", json.dumps({k: jw.get(k) for k in keys}, ensure_ascii=False))
obs = r.get("observation", {})
print("window domains  :", obs.get("domains"), " grandmasters:", obs.get("grandmasters"))
for p in ("A", "B"):
    l = r.get("links", {}).get(p, {})
    latest = l.get("latest") or {}
    print(f"link {p}: latest_seq={latest.get('sequence_id')} gm={latest.get('grandmaster_identity')} "
          f"valid_now={l.get('valid_now')} age={l.get('age_since_fresh_announce')}s "
          f"fresh_accepted={l.get('counters', {}).get('fresh_accepted')}")
if r.get("status") != "PASS_SHARED_MASTER":
    print("reasons:", json.dumps(r.get("reasons"), ensure_ascii=False))
    print("window_search:", json.dumps(r.get("window_search"), ensure_ascii=False)[:1200])
PY

echo "== 恢复两路发报 ..."
$C -X POST "$BASE/api/demo/A/pause" -d '{"paused":false}' >/dev/null
$C -X POST "$BASE/api/demo/B/pause" -d '{"paused":false}' >/dev/null
echo "已恢复 A/B；可在 $BASE/docs 继续交互式操作。"
