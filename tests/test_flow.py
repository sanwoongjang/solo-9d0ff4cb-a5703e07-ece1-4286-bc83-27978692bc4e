"""端到端业务流程测试：/docs、种子、复制未删源、删源守卫、整槽流程。"""
from __future__ import annotations

from fastapi.testclient import TestClient

from app.services import Drill


def _first_seeded_slot(client: TestClient) -> tuple[int, str]:
    inv = client.get("/api/inventory").json()
    for slot in inv["slots"]:
        if slot["status"] == "ok" and slot["counts"]["source_only"] > 0:
            return slot["slot"], slot["source_only"][0]["key"]
    raise AssertionError("no seeded slot with source-only keys")


def test_docs_and_openapi_served(client: TestClient) -> None:
    r = client.get("/health")
    assert r.status_code == 200 and r.json()["status"] == "ok"

    docs = client.get("/docs")
    assert docs.status_code == 200
    assert "swagger" in docs.text.lower()

    openapi = client.get("/openapi.json")
    assert openapi.status_code == 200
    paths = openapi.json()["paths"]
    for expected in [
        "/api/inventory",
        "/api/inventory/slots/{slot}",
        "/api/migration/replicate",
        "/api/migration/delete-source",
        "/api/slots/{slot}/replicate",
        "/api/slots/{slot}/delete-source",
        "/api/drill/faults",
    ]:
        assert expected in paths, f"missing path {expected}"

    index = client.get("/")
    assert index.status_code == 200 and "双节点演练" in index.text


def test_seed_initial_state_all_keys_on_source_only(client: TestClient, drill: Drill) -> None:
    ov = client.get("/api/overview").json()
    assert ov["nodes"]["node-a"]["key_count"] == 21
    assert ov["nodes"]["node-b"]["key_count"] == 0
    assert ov["tracked_slot_count"] >= 8

    inv = client.get("/api/inventory").json()
    assert inv["cluster_slots"] == 16384
    assert inv["consistency"]
    assert all(s["status"] == "ok" for s in inv["slots"])
    for slot in inv["slots"]:
        c = slot["counts"]
        assert c["both"] == 0 and c["target_only"] == 0
        assert c["source_only"] == c["source_total"]
        assert c["target_total"] == 0
    # 直接核对 SQLite 文件确实存在且各是独立库存
    assert drill.node_a.path.exists() and drill.node_b.path.exists()
    assert drill.node_a.path != drill.node_b.path


def test_replicate_without_delete_leaves_key_on_source(client: TestClient, drill: Drill) -> None:
    slot, key = _first_seeded_slot(client)

    # 复制前：源端有、目标端无
    assert drill.node_a.get_key(key) is not None
    assert drill.node_b.get_key(key) is None

    r = client.post("/api/migration/replicate", json={"key": key})
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["slot"] == slot
    assert body["outcome"] == "replicated"
    assert body["source_present"] is True and body["target_present"] is True

    # 关键断言 1：源 SQLite 库存里键仍然存在（复制≠删源）
    assert drill.node_a.get_key(key) is not None
    assert drill.node_b.get_key(key) is not None

    # HTTP 直查源库存同样可见
    rk = client.get(f"/api/keys?node=node-a&key={key}")
    assert rk.status_code == 200 and rk.json()["count"] == 1

    # 关键断言 2：同点清点中该键同时出现在 both
    inv = client.get(f"/api/inventory/slots/{slot}").json()
    entry = inv["slots"][0]
    both_keys = [k["key"] for k in entry["both"]]
    source_only_keys = [k["key"] for k in entry["source_only"]]
    assert key in both_keys
    assert key not in source_only_keys
    assert entry["counts"]["both"] == 1
    assert entry["counts"]["source_total"] == entry["counts"]["source_only"] + 1
    assert entry["phase"] == "migrating"


def test_replicate_is_idempotent(client: TestClient) -> None:
    _slot, key = _first_seeded_slot(client)
    r1 = client.post("/api/migration/replicate", json={"key": key})
    r2 = client.post("/api/migration/replicate", json={"key": key})
    assert r1.status_code == 200 and r2.status_code == 200
    assert r1.json()["outcome"] == "replicated"
    assert r2.json()["outcome"] == "already_replicated"


def test_delete_source_blocked_when_target_missing(client: TestClient, drill: Drill) -> None:
    slot, key = _first_seeded_slot(client)
    # 不复制，直接删源 -> 409
    r = client.post("/api/migration/delete-source", json={"key": key})
    assert r.status_code == 409
    body = r.json()
    assert body["error"] == "target_key_missing"
    assert "目标" in body["message"]

    # 源键必须原封不动
    assert drill.node_a.get_key(key) is not None
    inv = client.get(f"/api/inventory/slots/{slot}").json()["slots"][0]
    assert key in [k["key"] for k in inv["source_only"]]

    # 审计里留下 blocked 记录
    events = client.get(f"/api/audit/events?key={key}").json()["events"]
    assert any(e["action"] == "delete_source" and e["result"] == "blocked_target_missing" for e in events)


def test_delete_source_after_replicate_moves_to_target_only(client: TestClient, drill: Drill) -> None:
    slot, key = _first_seeded_slot(client)
    assert client.post("/api/migration/replicate", json={"key": key}).status_code == 200

    r = client.post("/api/migration/delete-source", json={"key": key})
    assert r.status_code == 200, r.text
    assert r.json()["outcome"] == "deleted"

    assert drill.node_a.get_key(key) is None
    assert drill.node_b.get_key(key) is not None

    inv = client.get(f"/api/inventory/slots/{slot}").json()["slots"][0]
    assert key in [k["key"] for k in inv["target_only"]]
    assert key not in [k["key"] for k in inv["both"]]
    assert key not in [k["key"] for k in inv["source_only"]]


def test_value_mismatch_guard_opt_in(client: TestClient, drill: Drill) -> None:
    slot, key = _first_seeded_slot(client)
    # 直接往目标写一个不同值（模拟复制异常/分叉）
    drill.node_b.put_key(slot, key, '{"different": true}', origin_node="node-a")
    r = client.post("/api/migration/delete-source", json={"key": key, "require_value_match": True})
    assert r.status_code == 409 and r.json()["error"] == "target_value_mismatch"
    assert drill.node_a.get_key(key) is not None  # 未删
    # 默认只校验“目标有键”，仍可删源
    r2 = client.post("/api/migration/delete-source", json={"key": key})
    assert r2.status_code == 200


def test_bulk_slot_flow_with_per_key_guard(client: TestClient) -> None:
    # 槽 4877 有 4 个同 tag 键
    slot = 4877
    inv0 = client.get(f"/api/inventory/slots/{slot}").json()["slots"][0]
    assert inv0["counts"]["source_total"] == 4

    # 只复制其中一个键
    key_one = "order:{batch-001}:meta"
    assert client.post("/api/migration/replicate", json={"key": key_one}).status_code == 200

    # 整槽删源：1 个成功，3 个被守卫拦截且仍在源端
    r = client.post(f"/api/slots/{slot}/delete-source")
    assert r.status_code == 200
    bulk = r.json()
    assert bulk["attempted"] == 4
    assert len(bulk["succeeded"]) == 1
    assert len(bulk["blocked"]) == 3
    assert {b["key"] for b in bulk["blocked"]} == {
        "order:{batch-001}:items",
        "order:{batch-001}:payment",
        "order:{batch-001}:shipping",
    }

    inv = client.get(f"/api/inventory/slots/{slot}").json()["slots"][0]
    assert key_one in [k["key"] for k in inv["target_only"]]
    assert len(inv["source_only"]) == 3
    assert inv["counts"]["both"] == 0

    # 整槽复制剩余键 -> 3 个 both；再整槽删源 -> 全部 target_only
    rr = client.post(f"/api/slots/{slot}/replicate")
    assert rr.status_code == 200 and rr.json()["attempted"] == 3
    inv = client.get(f"/api/inventory/slots/{slot}").json()["slots"][0]
    assert inv["counts"]["both"] == 3

    rd = client.post(f"/api/slots/{slot}/delete-source")
    assert rd.status_code == 200
    assert len(rd.json()["succeeded"]) == 3 and rd.json()["blocked"] == []

    inv = client.get(f"/api/inventory/slots/{slot}").json()["slots"][0]
    assert inv["phase"] == "target_owned"
    assert inv["counts"]["source_total"] == 0
    assert inv["counts"]["target_total"] == 4
    assert len(inv["target_only"]) == 4


def test_reset_restores_seed(client: TestClient) -> None:
    slot, key = _first_seeded_slot(client)
    client.post("/api/migration/replicate", json={"key": key})
    client.post("/api/migration/delete-source", json={"key": key})
    assert client.get("/api/overview").json()["nodes"]["node-a"]["key_count"] < 21

    r = client.post("/api/drill/reset", json={})
    assert r.status_code == 200 and r.json()["reset"] is True
    ov = client.get("/api/overview").json()
    assert ov["nodes"]["node-a"]["key_count"] == 21
    assert ov["nodes"]["node-b"]["key_count"] == 0
    inv = client.get(f"/api/inventory/slots/{slot}").json()["slots"][0]
    assert key in [k["key"] for k in inv["source_only"]]


def test_add_custom_key_registers_slot(client: TestClient, drill: Drill) -> None:
    r = client.post("/api/drill/keys", json={"key": "custom:drill:key-001", "value": '{"ok":true}'})
    assert r.status_code == 200, r.text
    body = r.json()
    from app.redis_slots import key_slot

    assert body["slot"] == key_slot("custom:drill:key-001")
    assert drill.node_a.get_key("custom:drill:key-001") is not None

    inv = client.get(f"/api/inventory/slots/{body['slot']}").json()["slots"][0]
    assert inv["status"] == "ok"
    assert "custom:drill:key-001" in [k["key"] for k in inv["source_only"]]


def test_invalid_slot_rejected(client: TestClient) -> None:
    assert client.get("/api/inventory/slots/16384").status_code == 422
    assert client.get("/api/inventory?slot=-1").status_code == 422
    assert client.get("/api/keys?node=redis-1").status_code == 422
