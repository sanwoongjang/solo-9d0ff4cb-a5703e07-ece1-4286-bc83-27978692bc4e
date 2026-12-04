"""同点清点的一致性、待查语义，以及快照与迁槽步骤的互斥原子性。"""
from __future__ import annotations

import threading
import time

from fastapi.testclient import TestClient

from app.services import Drill


def _mixed_state(client: TestClient) -> None:
    """制造混合现场：一个键 both、一个键 target_only、其余 source_only。"""
    inv = client.get("/api/inventory").json()
    slot = next(s["slot"] for s in inv["slots"] if s["status"] == "ok" and s["counts"]["source_total"] >= 2)
    keys = [k["key"] for k in client.get(f"/api/keys?node=node-a&slot={slot}").json()["keys"]]
    k_both, k_deleted = keys[0], keys[1]
    client.post("/api/migration/replicate", json={"key": k_both})
    client.post("/api/migration/replicate", json={"key": k_deleted})
    client.post("/api/migration/delete-source", json={"key": k_deleted})
    return slot, k_both, k_deleted


def test_three_lists_partition_union_with_counts(client: TestClient) -> None:
    slot, k_both, k_deleted = _mixed_state(client)
    inv = client.get("/api/inventory").json()
    entry = next(s for s in inv["slots"] if s["slot"] == slot)

    so = [k["key"] for k in entry["source_only"]]
    to = [k["key"] for k in entry["target_only"]]
    bo = [k["key"] for k in entry["both"]]

    # 三份名单两两不相交、各自无重复
    assert len(so) == len(set(so)) and len(to) == len(set(to)) and len(bo) == len(set(bo))
    assert not (set(so) & set(to))
    assert not (set(so) & set(bo))
    assert not (set(to) & set(bo))

    # 计数与名单长度、两端总数自洽
    c = entry["counts"]
    assert (c["source_only"], c["target_only"], c["both"]) == (len(so), len(to), len(bo))
    assert c["source_total"] == len(so) + len(bo)
    assert c["target_total"] == len(to) + len(bo)

    assert k_both in bo and k_deleted in to
    assert entry["phase"] == "migrating"


def test_snapshot_envelope_carries_point_in_time_metadata(client: TestClient) -> None:
    inv1 = client.get("/api/inventory").json()
    inv2 = client.get("/api/inventory").json()
    assert inv1["snapshot_id"] != inv2["snapshot_id"]
    assert inv1["taken_at"] and inv2["taken_at"]
    assert inv1["cluster_version"] == inv2["cluster_version"]  # 两次之间无写操作
    assert "lock" in inv1["consistency"] and "ATTACH" in inv1["consistency"]
    assert inv1["tracked_slot_count"] == len(inv1["slots"])


def test_pending_slot_marked_others_returned_normally(client: TestClient) -> None:
    inv = client.get("/api/inventory").json()
    candidates = [s["slot"] for s in inv["slots"] if s["status"] == "ok" and s["counts"]["source_total"] > 0]
    blocked_slot = candidates[0]
    other_slot = candidates[1]

    r = client.post(
        "/api/drill/faults",
        json={"scope": "slot", "slot": blocked_slot, "node": "node-b", "mode": "block_read"},
    )
    assert r.status_code == 200

    inv = client.get("/api/inventory").json()
    pend = next(s for s in inv["slots"] if s["slot"] == blocked_slot)
    ok_other = next(s for s in inv["slots"] if s["slot"] == other_slot)

    # 待查槽：状态、原因、三份名单一律 null（不能返回猜测名单）
    assert pend["status"] == "pending_check"
    assert pend["reason"] and "node-b" in pend["reason"]
    assert pend["source_only"] is None
    assert pend["target_only"] is None
    assert pend["both"] is None
    assert pend["counts"] is None

    # 其余槽照常返回完整名单
    assert ok_other["status"] == "ok"
    assert ok_other["source_only"] is not None
    assert ok_other["both"] is not None and ok_other["target_only"] is not None

    # 单槽端点同样待查
    one = client.get(f"/api/inventory/slots/{blocked_slot}").json()["slots"][0]
    assert one["status"] == "pending_check"

    # 故障列表可见
    faults = client.get("/api/drill/faults").json()
    assert any(f["slot"] == blocked_slot and f["node"] == "node-b" for f in faults["active_faults"])

    # 解除后恢复
    assert client.delete("/api/drill/faults").status_code == 200
    inv = client.get("/api/inventory").json()
    assert next(s for s in inv["slots"] if s["slot"] == blocked_slot)["status"] == "ok"


def test_node_wide_fault_marks_all_slots_pending(client: TestClient) -> None:
    r = client.post(
        "/api/drill/faults",
        json={"scope": "node", "node": "node-a", "mode": "block_read"},
    )
    assert r.status_code == 200
    inv = client.get("/api/inventory").json()
    assert inv["slots"] and all(s["status"] == "pending_check" for s in inv["slots"])
    assert all(s["source_only"] is None for s in inv["slots"])


def test_fault_request_validation(client: TestClient) -> None:
    assert client.post("/api/drill/faults", json={"scope": "slot", "mode": "block_read"}).status_code == 422
    assert client.post(
        "/api/drill/faults", json={"scope": "node", "mode": "block_read", "node": "redis-x"}
    ).status_code == 422
    assert client.post(
        "/api/drill/faults", json={"scope": "slot", "slot": 20000, "mode": "block_read"}
    ).status_code == 422


def test_snapshot_is_linearizable_against_mutation(drill: Drill) -> None:
    """确定性交错：快照持锁期间，复制步骤必须等待；快照看到的是复制前时点。"""
    inv0 = drill.inventory()
    slot = next(
        s.slot
        for s in inv0.slots
        if s.status == "ok" and s.counts is not None and s.counts.source_total > 0
    )
    entry = drill.inventory(slot).slots[0]
    key = entry.source_only[0].key

    drill.debug_snapshot_delay = 0.4
    snapshot_box: dict = {}

    def take_snapshot() -> None:
        snapshot_box["inv"] = drill.inventory(slot)

    t_snap = threading.Thread(target=take_snapshot)
    t_snap.start()
    time.sleep(0.15)  # 等快照进入锁内的延时窗口

    replicate_done = threading.Event()
    replicate_box: dict = {}

    def do_replicate() -> None:
        replicate_box["result"] = drill.replicate_key(key)
        replicate_done.set()

    t_rep = threading.Thread(target=do_replicate)
    t_rep.start()
    time.sleep(0.15)
    # 快照未结束（0.4s 延时），复制被同一把锁挡住
    assert not replicate_done.wait(timeout=0.1)
    assert t_rep.is_alive()

    t_snap.join(timeout=5)
    assert not t_snap.is_alive()
    snap_entry = snapshot_box["inv"].slots[0]
    # 快照时点早于复制：键仍只在源端
    assert key in [k.key for k in snap_entry.source_only]
    assert key not in [k.key for k in (snap_entry.both or [])]

    t_rep.join(timeout=5)
    assert replicate_done.is_set()
    drill.debug_snapshot_delay = 0.0

    # 复制完成后的新快照：键在 both
    after = drill.inventory(slot).slots[0]
    assert key in [k.key for k in after.both]
