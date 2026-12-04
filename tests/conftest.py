"""pytest 公共夹具：每个测试用独立临时数据目录与独立 Drill 实例。"""
from __future__ import annotations

import socket
import threading
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.main import create_app
from app.services import Drill

PROJECT_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture()
def drill(tmp_path: Path) -> Drill:
    d = Drill(tmp_path / "drill-data")
    d.seed_if_empty()
    yield d
    d.close()


@pytest.fixture()
def client(drill: Drill) -> TestClient:
    app = create_app(drill)
    with TestClient(app) as test_client:
        yield test_client


def _free_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])
    finally:
        sock.close()


@pytest.fixture()
def live_server(drill: Drill) -> str:
    """在后台线程中启动真实 uvicorn，返回 base URL（用于交错并发测试）。"""
    import httpx
    import uvicorn

    app = create_app(drill)
    port = _free_port()
    config = uvicorn.Config(
        app,
        host="127.0.0.1",
        port=port,
        log_level="error",
        lifespan="on",
        access_log=False,
    )
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, name="uvicorn-live-test", daemon=True)
    thread.start()

    base = f"http://127.0.0.1:{port}"
    deadline = time.time() + 20
    last_exc: Exception | None = None
    with httpx.Client(base_url=base, timeout=3) as http:
        while time.time() < deadline:
            try:
                if http.get("/health").status_code == 200:
                    break
            except Exception as exc:  # 服务还没起来
                last_exc = exc
                time.sleep(0.05)
        else:  # pragma: no cover
            raise AssertionError(f"uvicorn did not become healthy: {last_exc!r}")

    yield base

    server.should_exit = True
    thread.join(timeout=10)
