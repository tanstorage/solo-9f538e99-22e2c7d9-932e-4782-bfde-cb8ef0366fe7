#!/usr/bin/env bash
# Docker Compose 启动后的命令行演示流程（默认打 http://localhost:8000）。
# 用法：bash scripts/demo.sh [API_BASE]
set -euo pipefail
BASE="${1:-http://localhost:8000}"
C="curl -sS -H Content-Type:application/json"

show() { echo; echo "============================================================ $*"; }

show "1. 健康检查 / 两路 UDP 接收状态"
$C "$BASE/health" | python3 -m json.tool

show "2. 当前配置（通告有效期）"
$C "$BASE/api/settings" | python3 -m json.tool

show "3. 两路实时证据（最新 Announce / 计数 / 源端口）"
$C "$BASE/api/links" | python3 -m json.tool

show "4. 冗余验收：auto，稳定观察 5s，等待 20s（初始两路同主，历史证据足够即秒回）"
$C -X POST "$BASE/api/acceptance" \
  -d '{"stable_duration_s":5.0,"wait_timeout_s":20.0,"mode":"auto"}' \
  | python3 -m json.tool

show "5. 对链路 A 从同一源端口注入旧序号 seq=1（应被拒绝且不刷新有效期）"
$C -X POST "$BASE/api/demo/A/replay-old" -d '{"sequence":1}' | python3 -m json.tool

show "6. 将链路 A 的主钟更换为 00:11:22:33:44:55:66:09"
$C -X POST "$BASE/api/demo/A/grandmaster" \
  -d '{"identity":"00:11:22:33:44:55:66:09"}' | python3 -m json.tool

show "7. 再次验收（fresh，D=5/W=20）：换主后重新稳定 -> PASS_DIFFERENT_MASTERS"
$C -X POST "$BASE/api/acceptance" \
  -d '{"stable_duration_s":5.0,"wait_timeout_s":20.0,"mode":"fresh"}' \
  | python3 -m json.tool

show "8. 把 A 换回原主钟"
$C -X POST "$BASE/api/demo/A/grandmaster" \
  -d '{"identity":"00:11:22:33:44:55:66:01"}' | python3 -m json.tool

show "9. 暂停链路 B 发报 3 秒（观察有效期到期后的超时原因；演示后自动恢复）"
$C -X POST "$BASE/api/demo/B/pause" -d '{"paused":true}' >/dev/null
sleep 3
$C -X POST "$BASE/api/demo/B/pause" -d '{"paused":false}' >/dev/null
echo "已恢复 B"

show "完成。交互式演示请打开 $BASE/docs"
