#!/usr/bin/env bash
# 一键自测：求解器单测 + API/worker 池 pytest + 起真实 uvicorn 跑全部 HTTP 脚本。
# 用法：bash scripts/selftest.sh
# 可选环境变量：PORT（默认 8123）、PYTHON（解释器）、DOME_RECOMPUTE_DELAY_SECONDS（默认 1）。
set -euo pipefail

cd "$(dirname "$0")/.."
ROOT="$(pwd)"

PY="${PYTHON:-}"
if [ -z "$PY" ]; then
  if [ -x /tmp/domevenv/bin/python ]; then PY=/tmp/domevenv/bin/python; else PY=python3; fi
fi
echo "使用 Python: $PY ($($PY --version 2>&1))"

PORT="${PORT:-8123}"
export DOME_DB_PATH="$ROOT/data/selftest.db"
export DOME_ENABLE_RESET=true
export DOME_SEED_DEMO=false
export DOME_RECOMPUTE_DELAY_SECONDS="${DOME_RECOMPUTE_DELAY_SECONDS:-1}"
# 后台固定 2 槽；自测开启故障注入钩子，使 parallel_corrections_check.py 阶段 5 可实测。
export DOME_WORKER_CONCURRENCY="${DOME_WORKER_CONCURRENCY:-2}"
export DOME_FAULT_HOOK="${DOME_FAULT_HOOK:-true}"
rm -f "$DOME_DB_PATH" "$DOME_DB_PATH"-wal "$DOME_DB_PATH"-shm

echo "==================== 1/5 求解器单元测试 ===================="
"$PY" -m unittest tests.test_solver -v

echo "==================== 2/5 API 流程 + worker 池测试 (pytest) ===================="
"$PY" -m pytest tests/test_api_flow.py tests/test_worker_pool.py -v

echo "==================== 3/5 启动真实 uvicorn (port $PORT) ===================="
"$PY" -m uvicorn app.main:app --host 127.0.0.1 --port "$PORT" > /tmp/dome-selftest-uvicorn.log 2>&1 &
UVI_PID=$!
cleanup() {
  kill "$UVI_PID" 2>/dev/null || true
  for _ in $(seq 1 50); do
    kill -0 "$UVI_PID" 2>/dev/null || break
    sleep 0.1
  done
  kill -KILL "$UVI_PID" 2>/dev/null || true
}
trap cleanup EXIT

for _ in $(seq 1 60); do
  if curl -fsS "http://127.0.0.1:$PORT/api/health" >/dev/null 2>&1; then break; fi
  sleep 0.25
done
curl -fsS "http://127.0.0.1:$PORT/api/health" && echo

echo "==================== 4/5 HTTP 脚本：主演示 / E2E / 并发领单 ===================="
"$PY" scripts/demo_reject_correction.py --base-url "http://127.0.0.1:$PORT"
"$PY" scripts/e2e_checks.py --base-url "http://127.0.0.1:$PORT" --recompute-delay "$DOME_RECOMPUTE_DELAY_SECONDS"
"$PY" scripts/concurrency_check.py --base-url "http://127.0.0.1:$PORT"

echo "==================== 5/5 HTTP 脚本：并行/互斥/围栏/失败释放 实测 ===================="
"$PY" scripts/parallel_corrections_check.py --base-url "http://127.0.0.1:$PORT" --concurrency "$DOME_WORKER_CONCURRENCY"

echo
echo "ALL_SELFTESTS_PASSED"
