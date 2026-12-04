"""运行配置：数据目录可通过环境变量 DRILL_DATA_DIR 覆盖。

容器内由 docker-compose 设置为 /app/data（命名卷）；
本地直接运行时默认为当前工作目录下的 ./data。
"""
from __future__ import annotations

import os
from pathlib import Path

NODE_SOURCE = "node-a"  # 源节点：扩容前持有演练槽
NODE_TARGET = "node-b"  # 目标节点：新扩容节点

NODE_ROLES = {
    NODE_SOURCE: "source",
    NODE_TARGET: "target",
}


def default_data_dir() -> Path:
    env_dir = os.environ.get("DRILL_DATA_DIR", "").strip()
    if env_dir:
        return Path(env_dir)
    return Path.cwd() / "data"


def seed_on_startup() -> bool:
    return os.environ.get("SEED_ON_STARTUP", "1").strip() not in {"0", "false", "False", "no", "NO"}


def replicate_key_delay() -> float:
    """整槽复制每键之间的锁外延时（秒）。

    演练“慢放”开关：默认 0（关闭）。调大后整槽复制被拉长，便于在 /docs
    或演示脚本中观察“复制期间清点/他槽迁移/复位照常完成”的并发行为。
    """
    raw = os.environ.get("DRILL_REPLICATE_KEY_DELAY", "0").strip()
    try:
        return max(0.0, float(raw))
    except ValueError:
        return 0.0
