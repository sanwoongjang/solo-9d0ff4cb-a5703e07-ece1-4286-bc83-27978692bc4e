#!/usr/bin/env python3
"""整槽复制并发行为演示：跨槽并发、同槽改值、复制中复位。

对**已启动**的服务运行（建议服务以慢放开关启动，便于观察交错）::

    DRILL_REPLICATE_KEY_DELAY=0.1 uvicorn app.main:app --host 0.0.0.0 --port 8000
    python3 scripts/demo_concurrent_replicate.py            # 默认 http://127.0.0.1:8000

只用 Python 标准库。三个场景各自复位现场、并发驱动、断言并打印实测结果：

1. 跨槽并发：槽 4877 整槽复制期间，另一槽的复制+删源与全量清点都先于此完成；
2. 同槽改值：复制进行中改写同槽 4 键，复制按写入后的值收敛（目标端同值副本）；
3. 复制中复位：复位不等复制结束即完成；旧复制收到 409 replication_interrupted，
   复位后目标端无残留写入、台账无新事件。
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

BASE_URL = os.environ.get("BASE_URL", "http://127.0.0.1:8000").rstrip("/")

SLOT = 4877  # order:{batch-001}:* 四个 hash-tag 键所在槽
SEED_KEYS = [
    "order:{batch-001}:meta",
    "order:{batch-001}:items",
    "order:{batch-001}:payment",
    "order:{batch-001}:shipping",
]
OTHER_KEY = "cart:user:1001"  # 另一槽的种子键（跨槽场景用）
EXTRA_KEYS = 12  # 演示前给槽 4877 追加的键数，拉长整槽复制窗口

_passed = 0


def check(name: str, condition: bool, detail: str = "") -> None:
    global _passed
    if condition:
        _passed += 1
        print(f"  PASS  {name}")
    else:
        print(f"  FAIL  {name}  {detail}")
        raise AssertionError(f"check failed: {name} {detail}")


def request(method: str, path: str, body: dict | None = None):
    url = BASE_URL + path
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        return exc.code, json.loads(raw) if raw else {}


def reset() -> None:
    status, body = request("POST", "/api/drill/reset", {})
    assert status == 200 and body["reset"] is True, f"reset failed: {status} {body}"


def pad_slot_with_extra_keys() -> None:
    """给槽 4877 追加 EXTRA_KEYS 个同 tag 键，把整槽复制拉成“大槽”。"""
    for i in range(EXTRA_KEYS):
        status, body = request(
            "POST", "/api/drill/keys",
            {"key": f"order:{{batch-001}}:extra-{i:02d}", "value": f'{{"extra":{i}}}'},
        )
        assert status == 200 and body["slot"] == SLOT, f"pad key failed: {status} {body}"


def start_bulk_replicate(box: dict) -> threading.Thread:
    def _run() -> None:
        box["started_at"] = time.monotonic()
        box["status"], box["body"] = request("POST", f"/api/slots/{SLOT}/replicate")
        box["finished_at"] = time.monotonic()

    t = threading.Thread(target=_run, name="bulk-replicate", daemon=True)
    t.start()
    return t


def wait_bulk_started(box: dict, timeout: float = 10.0) -> None:
    """等到整槽复制确实开始（目标端该槽已出现至少一个键）。"""
    deadline = time.time() + timeout
    while time.time() < deadline:
        status, body = request("GET", f"/api/keys?node=node-b&slot={SLOT}")
        if status == 200 and body["count"] > 0:
            return
        time.sleep(0.01)
    raise AssertionError("整槽复制未在预期时间内开始（服务是否开启了慢放开关？）")


def scenario_cross_slot() -> None:
    print("-- 场景 1：跨槽并发 —— 大槽复制期间完成他槽迁移与清点 --")
    reset()
    pad_slot_with_extra_keys()
    box: dict = {}
    t = start_bulk_replicate(box)
    wait_bulk_started(box)

    t0 = time.monotonic()
    status, rep = request("POST", "/api/migration/replicate", {"key": OTHER_KEY})
    check("他槽单键复制在整槽复制期间完成", status == 200 and rep["outcome"] == "replicated", str(rep))
    status, dele = request("POST", "/api/migration/delete-source", {"key": OTHER_KEY})
    check("他槽守卫删源在整槽复制期间完成", status == 200 and dele["outcome"] == "deleted", str(dele))
    status, inv = request("GET", "/api/inventory")
    check("全量清点在整槽复制期间完成", status == 200 and inv["slots"], f"status={status}")
    ops_elapsed = time.monotonic() - t0

    check("上述操作完成时整槽复制仍在进行", "finished_at" not in box,
          f"bulk finished too early: {box.get('status')}")
    t.join(timeout=30)
    bulk_elapsed = box["finished_at"] - box["started_at"]
    check("整槽复制最终成功完成",
          box["status"] == 200 and box["body"]["attempted"] == 4 + EXTRA_KEYS,
          f"status={box['status']} body={str(box['body'])[:200]}")
    print(f"  INFO  他槽迁移+清点耗时 {ops_elapsed:.2f}s；整槽复制总耗时 {bulk_elapsed:.2f}s")


def scenario_same_slot_rewrite() -> None:
    print("-- 场景 2：同槽改值 —— 复制期间改写，按写入后的状态收敛 --")
    reset()
    pad_slot_with_extra_keys()
    box: dict = {}
    t = start_bulk_replicate(box)
    wait_bulk_started(box)

    new_value = '{"order_id":"batch-001","status":"REWRITTEN-DURING-REPLICATE"}'
    for key in SEED_KEYS:
        status, _body = request("POST", "/api/drill/keys", {"key": key, "value": new_value})
        assert status == 200, f"rewrite failed for {key}"
    print(f"  INFO  已在复制进行中改写 {len(SEED_KEYS)} 个同槽键的值")

    t.join(timeout=30)
    check("整槽复制成功结束（响应格式不变）",
          box["status"] == 200 and box["body"]["action"] == "replicate_slot"
          and isinstance(box["body"]["succeeded"], list),
          f"status={box.get('status')} body={str(box.get('body'))[:200]}")

    status, src = request("GET", f"/api/keys?node=node-a&slot={SLOT}")
    status2, tgt = request("GET", f"/api/keys?node=node-b&slot={SLOT}")
    assert status == 200 and status2 == 200
    src_map = {k["key"]: k["value_sha256"] for k in src["keys"]}
    tgt_map = {k["key"]: k["value_sha256"] for k in tgt["keys"]}
    check("源端仍有的每个键在目标端都有同值副本",
          all(tgt_map.get(k) == v for k, v in src_map.items()),
          f"diff={ {k: (v, tgt_map.get(k)) for k, v in src_map.items() if tgt_map.get(k) != v} }")
    status, tgt_meta = request("GET", "/api/keys?node=node-b&key=" + urllib.parse.quote(SEED_KEYS[0]))
    check("目标端保存的是改写后的新值",
          status == 200 and tgt_meta["keys"][0]["value"] == new_value,
          str(tgt_meta)[:200])


def scenario_reset_interrupt() -> None:
    print("-- 场景 3：复制中复位 —— 旧复制报中断，复位后不再写库存/台账 --")
    reset()
    pad_slot_with_extra_keys()
    box: dict = {}
    t = start_bulk_replicate(box)
    wait_bulk_started(box)

    t0 = time.monotonic()
    status, body = request("POST", "/api/drill/reset", {})
    reset_elapsed = time.monotonic() - t0
    check("复位在整槽复制期间完成（无需等复制结束）",
          status == 200 and body["reset"] is True, f"status={status}")
    t.join(timeout=30)

    check("未完成的旧复制报 409 replication_interrupted",
          box["status"] == 409 and box["body"].get("error") == "replication_interrupted",
          f"status={box.get('status')} body={str(box.get('body'))[:200]}")

    status, overview = request("GET", "/api/overview")
    check("复位后目标端无旧复制残留（node-b 键数 0，node-a 重灌 21 键）",
          status == 200 and overview["nodes"]["node-b"]["key_count"] == 0
          and overview["nodes"]["node-a"]["key_count"] == 21,
          str(overview["nodes"]))
    status, events = request("GET", "/api/audit/events?limit=100")
    check("复位后台账无旧复制写入的新事件", status == 200 and events["events"] == [],
          f"events={str(events)[:200]}")

    status, bulk = request("POST", f"/api/slots/{SLOT}/replicate")
    check("复位后的新现场可重新整槽复制并成功",
          status == 200 and bulk["attempted"] == 4, f"status={status} {str(bulk)[:200]}")
    print(f"  INFO  复位耗时 {reset_elapsed:.2f}s；旧复制在复位后报中断")


def main() -> int:
    print(f"== 整槽复制并发演示目标: {BASE_URL} ==")
    status, health = request("GET", "/health")
    check("GET /health -> 200", status == 200 and health["status"] == "ok", f"status={status}")
    print("  INFO  本演示需要服务以 DRILL_REPLICATE_KEY_DELAY>0 启动（慢放整槽复制）")
    scenario_cross_slot()
    scenario_same_slot_rewrite()
    scenario_reset_interrupt()
    print(f"\n== 全部 {_passed} 项演示断言通过：{BASE_URL} ==")
    return 0


if __name__ == "__main__":
    sys.exit(main())
