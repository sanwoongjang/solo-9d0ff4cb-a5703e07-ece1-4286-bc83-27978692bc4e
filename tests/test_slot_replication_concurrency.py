"""整槽复制并发优化专项测试。

覆盖本次优化的三个场景：
1. 跨槽并发：大槽整槽复制期间，其他槽的迁移步骤与清点能在复制结束前完成；
2. 同槽改值：复制期间同槽键被改写，复制按写入后的状态收敛（同值副本）；
3. 复制中复位：复位无需等复制结束即可完成；未完成的旧复制报中断（409），
   且复位后不再写库存或台账。
"""
from __future__ import annotations

import threading
import time

import httpx
import pytest

from app.redis_slots import key_slot
from app.services import Drill, DrillError

SLOT_A = 4877  # order:{batch-001}:* 四个 hash-tag 键所在槽
KEYS_A = [
    "order:{batch-001}:meta",
    "order:{batch-001}:items",
    "order:{batch-001}:payment",
    "order:{batch-001}:shipping",
]
KEY_B = "cart:user:1001"  # 另一个槽的键，用于跨槽并发


def _wait_replication_started(drill: Drill, slot: int, timeout: float = 5.0) -> None:
    """等到整槽复制确实开始（目标端该槽已出现至少一个键）。"""
    deadline = time.time() + timeout
    while drill.node_b.count_slot(slot) == 0:
        assert time.time() < deadline, "整槽复制未在预期时间内开始"
        time.sleep(0.005)


def test_cross_slot_operations_complete_during_bulk_replicate(drill: Drill) -> None:
    """槽 4877 整槽复制进行中：另一槽的复制+删源、以及清点，都先于此完成。"""
    drill.debug_replicate_key_delay = 0.08  # 4 键 => 整槽复制至少 ~0.4s
    done = threading.Event()
    box: dict = {}

    def bulk() -> None:
        box["result"] = drill.replicate_slot(SLOT_A)
        done.set()

    t = threading.Thread(target=bulk, name="bulk-replicate")
    t.start()
    try:
        _wait_replication_started(drill, SLOT_A)

        # 另一个槽的完整迁移步骤：复制 + 守卫删源
        slot_b = key_slot(KEY_B)
        assert slot_b != SLOT_A
        rep = drill.replicate_key(KEY_B)
        assert rep.outcome == "replicated"
        dele = drill.delete_source_key(KEY_B)
        assert dele.outcome == "deleted"

        # 清点（全槽 + 单槽）也能在期间完成
        inv_all = drill.inventory()
        assert inv_all.slots
        inv_one = drill.inventory(slot=SLOT_A)
        assert inv_one.slots[0].status == "ok"

        # 大槽的整槽复制此时必须仍未结束（否则“期间完成”无从谈起）
        assert not done.is_set()
        assert t.is_alive()

        # 他槽迁移结果已经生效：KEY_B 只在目标端
        assert drill.node_a.get_key(KEY_B) is None
        assert drill.node_b.get_key(KEY_B) is not None
    finally:
        t.join(timeout=15)
    assert not t.is_alive()

    # 整槽复制正常结束：4 键全部复制，响应格式不变
    result = box["result"]
    assert result.slot == SLOT_A
    assert result.action == "replicate_slot"
    assert result.attempted == 4
    assert len(result.succeeded) == 4
    assert result.blocked == []
    for key in KEYS_A:
        assert drill.node_b.get_key(key) is not None


def test_same_slot_rewrite_during_replicate_converges_to_new_value(drill: Drill) -> None:
    """复制期间同槽键被改写：复制按写入后的状态完成（目标端同值副本）。"""
    drill.debug_replicate_key_delay = 0.08
    box: dict = {}

    def bulk() -> None:
        box["result"] = drill.replicate_slot(SLOT_A)

    t = threading.Thread(target=bulk, name="bulk-replicate")
    t.start()
    _wait_replication_started(drill, SLOT_A)  # 至少第一个键已按旧值复制

    # 复制进行中，把同槽 4 个键全部改写成新值（写入先于复制完成生效）
    new_values = {key: f'{{"key":"{key}","version":"rewritten-during-replicate"}}' for key in KEYS_A}
    for key, value in new_values.items():
        drill.add_key(key, value)  # 默认写入源节点 node-a

    t.join(timeout=15)
    assert not t.is_alive()
    result = box["result"]

    # 有键在复制期间被改写 -> 至少一轮补复制，处理次数不少于键数
    assert result.attempted >= len(KEYS_A)

    # 成功时：源端仍有的每个键在目标端都有“同值副本”（改写后的新值）
    for key, value in new_values.items():
        src = drill.node_a.get_key(key)
        tgt = drill.node_b.get_key(key)
        assert src is not None and src.value == value
        assert tgt is not None, f"{key} 未复制到目标端"
        assert tgt.value == value, f"{key} 目标端仍是旧值"
        assert tgt.value_sha256 == src.value_sha256

    # 清点口径同样确认 4 键 both 且值一致
    entry = drill.inventory(slot=SLOT_A).slots[0]
    assert entry.counts is not None and entry.counts.both == 4


def test_reset_during_bulk_replicate_interrupts_and_blocks_stale_writes(drill: Drill) -> None:
    """复制中复位：复位立即完成；旧复制报中断；复位后不再写库存/台账。"""
    drill.debug_replicate_key_delay = 0.15  # 4 键 => 不中断的话至少 ~0.6s
    box: dict = {}

    def bulk() -> None:
        try:
            drill.replicate_slot(SLOT_A)
            box["outcome"] = "finished"
        except DrillError as exc:
            box["outcome"] = "interrupted"
            box["exc"] = exc

    t = threading.Thread(target=bulk, name="bulk-replicate")
    t.start()
    _wait_replication_started(drill, SLOT_A)

    # 复位在整槽复制进行中发起，且无需等复制结束就能完成
    t0 = time.monotonic()
    summary = drill.reset()
    elapsed = time.monotonic() - t0
    assert summary["reset"] is True
    assert elapsed < 0.6, f"复位耗时 {elapsed:.3f}s，疑似被整槽复制阻塞"

    t.join(timeout=15)
    assert not t.is_alive()

    # 未完成的旧复制必须报中断
    assert box["outcome"] == "interrupted"
    exc = box["exc"]
    assert exc.code == "replication_interrupted"
    assert exc.status_code == 409
    assert exc.extra["slot"] == SLOT_A
    assert exc.extra["interrupted_by"] == "drill_reset"

    # 复位后旧复制不得再写库存：node-b 保持复位后的空库存，node-a 是重灌的 21 键
    assert drill.node_b.count_all() == 0
    assert drill.node_a.count_all() == 21

    # 复位后旧复制不得再写台账：事件表为空、版本归零（中断路径不写事件）
    assert drill.control.list_events(limit=1000) == []
    assert drill.control.get_version() == 0

    # 复位后的新现场可重新发起整槽复制并成功（新代际不受旧中断影响）
    drill.debug_replicate_key_delay = 0.0
    result = drill.replicate_slot(SLOT_A)
    assert result.attempted == 4
    assert drill.node_b.count_slot(SLOT_A) == 4


def test_reset_interrupt_over_http(live_server: str, drill: Drill) -> None:
    """HTTP 端到端：复制中复位 -> 旧复制 409 replication_interrupted，复位后无残留。"""
    drill.debug_replicate_key_delay = 0.1
    box: dict = {}

    def bulk() -> None:
        with httpx.Client(base_url=live_server, timeout=15) as client:
            resp = client.post(f"/api/slots/{SLOT_A}/replicate")
            box["status"] = resp.status_code
            box["body"] = resp.json()

    with httpx.Client(base_url=live_server, timeout=15) as client:
        assert client.post("/api/drill/reset", json={}).status_code == 200

        t = threading.Thread(target=bulk, name="bulk-replicate-http")
        t.start()
        _wait_replication_started(drill, SLOT_A)

        # 复位在复制期间完成
        resp = client.post("/api/drill/reset", json={})
        assert resp.status_code == 200 and resp.json()["reset"] is True

        t.join(timeout=15)
        assert not t.is_alive()

        # 旧复制报中断：409 + 统一错误格式
        assert box["status"] == 409
        body = box["body"]
        assert body["error"] == "replication_interrupted"
        assert body["slot"] == SLOT_A
        assert "message" in body

        # 复位后目标端无旧复制的残留写入
        overview = client.get("/api/overview").json()
        assert overview["nodes"]["node-b"]["key_count"] == 0
        assert overview["nodes"]["node-a"]["key_count"] == 21
        events = client.get("/api/audit/events?limit=100").json()["events"]
        assert events == []

        # 新现场重新整槽复制成功
        drill.debug_replicate_key_delay = 0.0
        resp = client.post(f"/api/slots/{SLOT_A}/replicate")
        assert resp.status_code == 200
        assert resp.json()["attempted"] == 4


def test_bulk_replicate_response_format_unchanged(drill: Drill) -> None:
    """回归：无并发干扰时，整槽复制响应格式与逐键结果同优化前一致。"""
    result = drill.replicate_slot(SLOT_A)
    assert result.slot == SLOT_A
    assert result.action == "replicate_slot"
    assert result.attempted == 4
    assert result.blocked == []
    assert [r.key for r in result.succeeded] == sorted(KEYS_A)
    assert all(r.action == "replicate" for r in result.succeeded)
    assert all(r.outcome == "replicated" for r in result.succeeded)
    assert all(r.source_present and r.target_present for r in result.succeeded)
    # 幂等重放：全部 already_replicated
    again = drill.replicate_slot(SLOT_A)
    assert again.attempted == 4
    assert all(r.outcome == "already_replicated" for r in again.succeeded)


def test_same_slot_delete_source_during_replicate_is_skipped(drill: Drill) -> None:
    """复制期间同槽键被并发删源（同槽写入先生效）：整槽复制跳过该键并照常成功。"""
    drill.debug_replicate_key_delay = 0.08
    # list_slot 按 key 排序，shipping 最后处理；在复制头键窗口内把它并发迁走
    last_key = "order:{batch-001}:shipping"
    box: dict = {}

    def bulk() -> None:
        box["result"] = drill.replicate_slot(SLOT_A)

    t = threading.Thread(target=bulk, name="bulk-replicate")
    t.start()
    _wait_replication_started(drill, SLOT_A)

    # 并发完成该键的 复制+删源（先于整槽复制处理到它）
    assert drill.replicate_key(last_key).outcome == "replicated"
    assert drill.delete_source_key(last_key).outcome == "deleted"

    t.join(timeout=15)
    assert not t.is_alive()
    result = box["result"]

    # 整槽复制照常成功：3 键复制、被删源的键列入 blocked 并说明原因
    assert result.attempted == 4
    assert {r.key for r in result.succeeded} == set(KEYS_A) - {last_key}
    assert [b.key for b in result.blocked] == [last_key]
    assert result.blocked[0].reason == "source_key_missing"

    # 最终状态自洽：被删源的键在 target_only，其余 3 键 both
    entry = drill.inventory(slot=SLOT_A).slots[0]
    assert entry.counts is not None
    assert entry.counts.both == 3
    assert last_key in [k.key for k in entry.target_only]
    # 源端仍有的每个键在目标端都有同值副本
    for row in drill.node_a.list_slot(SLOT_A):
        tgt = drill.node_b.get_key(row.key)
        assert tgt is not None and tgt.value_sha256 == row.value_sha256


@pytest.mark.parametrize("reseed", [True, False])
def test_reset_variants_interrupt_bulk_replicate(drill: Drill, reseed: bool) -> None:
    """reseed=true/false 两种复位都能中断进行中的整槽复制。"""
    drill.debug_replicate_key_delay = 0.1
    box: dict = {}

    def bulk() -> None:
        try:
            drill.replicate_slot(SLOT_A)
            box["outcome"] = "finished"
        except DrillError as exc:
            box["outcome"] = exc.code

    t = threading.Thread(target=bulk)
    t.start()
    _wait_replication_started(drill, SLOT_A)
    drill.reset(reseed=reseed)
    t.join(timeout=15)
    assert box["outcome"] == "replication_interrupted"
    expected_source = 21 if reseed else 0
    assert drill.node_a.count_all() == expected_source
    assert drill.node_b.count_all() == 0
