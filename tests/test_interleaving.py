"""清点与迁槽交错的真实 HTTP 并发测试（uvicorn + 多线程读者 + 迁移者）。"""
from __future__ import annotations

import random
import threading
import time

import httpx


def _assert_snapshot_coherent(body: dict) -> None:
    """对任意一份清点快照做内部一致性校验。"""
    assert body["snapshot_id"]
    assert isinstance(body["cluster_version"], int)
    for slot in body["slots"]:
        if slot["status"] == "pending_check":
            assert slot["source_only"] is None
            assert slot["target_only"] is None
            assert slot["both"] is None
            assert slot["counts"] is None
            continue
        so = [k["key"] for k in slot["source_only"]]
        to = [k["key"] for k in slot["target_only"]]
        bo = [k["key"] for k in slot["both"]]
        assert len(so) == len(set(so))
        assert not (set(so) & set(to))
        assert not (set(so) & set(bo))
        assert not (set(to) & set(bo))
        c = slot["counts"]
        assert c["source_only"] == len(so)
        assert c["target_only"] == len(to)
        assert c["both"] == len(bo)
        assert c["source_total"] == len(so) + len(bo)
        assert c["target_total"] == len(to) + len(bo)


def test_replicated_not_deleted_observed_during_interleaving(live_server: str) -> None:
    """读者持续清点；迁移者对槽 4877 先整槽复制并停留，再逐键删源。

    必须有读者在“已复制、未删源”窗口观察到全部 4 键位于 both，
    且每份快照都自洽；最终 4 键全部 target_only。
    """
    base = live_server
    collected: list[dict] = []
    collected_lock = threading.Lock()
    stop = threading.Event()

    def reader(worker_id: int) -> None:
        client = httpx.Client(base_url=base, timeout=10)
        try:
            while not stop.is_set():
                r = client.get("/api/inventory")
                assert r.status_code == 200, r.text
                body = r.json()
                _assert_snapshot_coherent(body)
                with collected_lock:
                    collected.append(body)
                r2 = client.get("/api/inventory/slots/4877")
                assert r2.status_code == 200
                one = r2.json()
                _assert_snapshot_coherent(one)
                with collected_lock:
                    collected.append(one)
                time.sleep(0.001 * worker_id)
        finally:
            client.close()

    readers = [threading.Thread(target=reader, args=(i + 1,), daemon=True) for i in range(4)]
    for t in readers:
        t.start()

    with httpx.Client(base_url=base, timeout=10) as mig:
        # 复位到干净种子现场
        r = mig.post("/api/drill/reset", json={})
        assert r.status_code == 200

        # 整槽复制（4 键全部到目标，源端一个不删）
        r = mig.post("/api/slots/4877/replicate")
        assert r.status_code == 200 and r.json()["attempted"] == 4

        # 停留 0.6s，给并发读者充分窗口观察“复制后未删源”
        time.sleep(0.6)

        # 逐键删源，每步之间留出交错窗口
        keys = [
            "order:{batch-001}:meta",
            "order:{batch-001}:items",
            "order:{batch-001}:payment",
            "order:{batch-001}:shipping",
        ]
        for key in keys:
            r = mig.post("/api/migration/delete-source", json={"key": key})
            assert r.status_code == 200, r.text
            time.sleep(0.12)

        # 最终状态
        final = mig.get("/api/inventory/slots/4877").json()["slots"][0]
        assert final["phase"] == "target_owned"
        assert len(final["target_only"]) == 4
        assert final["source_only"] == [] and final["both"] == []

    stop.set()
    for t in readers:
        t.join(timeout=10)
        assert not t.is_alive()

    assert len(collected) >= 20  # 确实发生了大量交错清点

    # 在所有交错快照中，至少有一份观察到槽 4877 的完整 both 窗口
    saw_full_both = False
    for body in collected:
        entry = next((s for s in body["slots"] if s["slot"] == 4877), None)
        if entry is None or entry["status"] != "ok":
            continue
        if entry["counts"]["both"] == 4:
            saw_full_both = True
    assert saw_full_both, "交错清点未捕获到‘整槽已复制未删源’的 both=4 时点"
    # 删源在整槽复制完成之后逐键进行，最终状态由下方断言收敛校验。


def test_randomized_inventory_migration_stress(live_server: str) -> None:
    """随机交错压测：多读者 + 随机复制/删源，任何快照都不得撕裂，服务不得 5xx。"""
    base = live_server
    rng = random.Random(20261203)
    snapshots: list[dict] = []
    snap_lock = threading.Lock()
    errors: list[str] = []
    stop = threading.Event()

    def reader(worker_id: int) -> None:
        client = httpx.Client(base_url=base, timeout=10)
        try:
            while not stop.is_set():
                try:
                    r = client.get("/api/inventory")
                    if r.status_code != 200:
                        with snap_lock:
                            errors.append(f"reader {worker_id} status {r.status_code}: {r.text[:200]}")
                        continue
                    body = r.json()
                    _assert_snapshot_coherent(body)
                    with snap_lock:
                        snapshots.append(body)
                    if rng.random() < 0.5:
                        slot = rng.choice(body["slots"])["slot"]
                        r2 = client.get(f"/api/inventory/slots/{slot}")
                        if r2.status_code == 200:
                            one = r2.json()
                            _assert_snapshot_coherent(one)
                            with snap_lock:
                                snapshots.append(one)
                except Exception as exc:
                    with snap_lock:
                        errors.append(f"reader {worker_id}: {type(exc).__name__}: {exc}")
                time.sleep(rng.uniform(0.0, 0.003))
        finally:
            client.close()

    readers = [threading.Thread(target=reader, args=(i,), daemon=True) for i in range(6)]
    for t in readers:
        t.start()

    try:
        with httpx.Client(base_url=base, timeout=10) as mig:
            mig.post("/api/drill/reset", json={})
            inv = mig.get("/api/inventory").json()
            work_slots = [
                s["slot"] for s in inv["slots"]
                if s["status"] == "ok" and s["counts"]["source_total"] > 0
            ]
            rng.shuffle(work_slots)
            # 对所有有种子键的槽做完整的 复制→删源 循环，制造真实交错
            for slot in work_slots:
                keys = [
                    k["key"]
                    for k in mig.get(f"/api/keys?node=node-a&slot={slot}").json()["keys"]
                ]
                rng.shuffle(keys)
                for key in keys:
                    r = mig.post("/api/migration/replicate", json={"key": key})
                    if r.status_code != 200:
                        errors.append(f"replicate {key}: {r.status_code} {r.text[:200]}")
                    time.sleep(rng.uniform(0.0, 0.004))
                    # 约一半概率先清点再删，放大交错
                    if rng.random() < 0.5:
                        mig.get(f"/api/inventory/slots/{slot}")
                    r = mig.post("/api/migration/delete-source", json={"key": key})
                    if r.status_code != 200:
                        errors.append(f"delete {key}: {r.status_code} {r.text[:200]}")
                    time.sleep(rng.uniform(0.0, 0.004))
    finally:
        stop.set()
        for t in readers:
            t.join(timeout=10)

    assert not errors, "并发过程中出现错误:\n" + "\n".join(errors[:10])
    assert len(snapshots) > 50

    # 全部迁移完成后收敛：源节点键数为 0（复位后的种子键都走完流程）
    with httpx.Client(base_url=base, timeout=10) as check:
        ov = check.get("/api/overview").json()
        assert ov["nodes"]["node-a"]["key_count"] == 0
        assert ov["nodes"]["node-b"]["key_count"] == 21
        final_inv = check.get("/api/inventory").json()
        for s in final_inv["slots"]:
            if s["status"] == "ok" and s["counts"]["target_total"] > 0:
                assert s["counts"]["source_total"] == 0
                assert s["phase"] == "target_owned"
