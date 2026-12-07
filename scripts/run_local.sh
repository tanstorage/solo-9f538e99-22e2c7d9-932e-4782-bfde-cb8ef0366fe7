#!/usr/bin/env bash
# 不使用 Docker 时的本地一键启动（需要先 pip install -r requirements.txt）。
# 启动后：
#   验收 API 文档： http://127.0.0.1:8000/docs
#   样例控制文档：  http://127.0.0.1:8081/docs
set -euo pipefail
cd "$(dirname "$0")/.."
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
if [ -z "${PY:-}" ]; then
  if [ -x "$PWD/.venv/bin/python" ]; then
    PY="$PWD/.venv/bin/python"
  else
    PY="python3"
  fi
fi
echo "使用解释器：$PY"

PTP_A_BIND="127.0.0.1:32001" PTP_B_BIND="127.0.0.1:32002" \
ANNOUNCE_VALIDITY_S="3.0" \
DEMO_CONTROL_A_BASE="http://127.0.0.1:8081" \
DEMO_CONTROL_B_BASE="http://127.0.0.1:8081" \
"$PY" -m uvicorn app.main:app --host 127.0.0.1 --port 8000 &
API_PID=$!

"$PY" -m sample.simulator --both \
  --control-host 127.0.0.1 --control-port 8081 \
  --bind-host 127.0.0.1 \
  --target-a 127.0.0.1 --target-port-a 32001 \
  --target-b 127.0.0.1 --target-port-b 32002 \
  --source-port-a 32101 --source-port-b 32102 \
  --interval 1.0 --domain 0 \
  --gm-a "00:11:22:33:44:55:66:01" --gm-b "00:11:22:33:44:55:66:01" &
SMP_PID=$!

trap 'kill "$API_PID" "$SMP_PID" 2>/dev/null || true' EXIT INT TERM
echo "API:  http://127.0.0.1:8000/docs"
echo "SAMPLE: http://127.0.0.1:8081/docs"
wait
