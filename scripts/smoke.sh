#!/usr/bin/env bash
# 等待服务就绪后运行端到端冒烟脚本（仅需 python3 与 curl 可选）。
set -euo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"
export BASE_URL

echo "[smoke] waiting for ${BASE_URL}/health ..."
for i in $(seq 1 60); do
  if python3 - <<PY
import json, urllib.request, sys
try:
    with urllib.request.urlopen("${BASE_URL}/health", timeout=2) as r:
        sys.exit(0 if r.status == 200 else 1)
except Exception:
    sys.exit(1)
PY
  then
    echo "[smoke] service is up after ${i} tries"
    break
  fi
  sleep 1
done

python3 "$(dirname "$0")/smoke.py"
