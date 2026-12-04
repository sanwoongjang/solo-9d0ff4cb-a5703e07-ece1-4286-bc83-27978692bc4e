"""把 scripts/smoke.py 当作子进程 against 真实 uvicorn 跑一遍。"""
from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SMOKE = PROJECT_ROOT / "scripts" / "smoke.py"


def test_smoke_script_end_to_end(live_server: str) -> None:
    env = dict(os.environ)
    env["BASE_URL"] = live_server
    proc = subprocess.run(
        [sys.executable, str(SMOKE)],
        cwd=str(PROJECT_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert proc.returncode == 0, (
        f"smoke.py failed (exit {proc.returncode})\n"
        f"STDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
    )
    assert "全部" in proc.stdout and "检查通过" in proc.stdout
    # 关键场景必须在脚本输出中出现
    assert "复制后源节点库存仍有该键（未删源）" in proc.stdout
    assert "目标无键删源 -> 409 target_key_missing" in proc.stdout
    assert "标记 pending_check 且名单为 null" in proc.stdout
