"""演练编排层：把两个节点的 SQLite 库存组织成迁槽流程与同点清点。

一致性模型（“三份名单须来自同一时点”）：

1. :attr:`Drill.lock` 是进程内一把可重入锁，**所有迁槽写步骤**与
   **每一次清点快照**都在同一把锁内完成 —— 清点期间不可能有任何
   复制/删源步骤插进来，三份名单对应一个线性化时点。
2. 清点读取走 :class:`~app.storage.PairSnapshot`：一条 SQLite 连接
   ATTACH 两个节点库，显式 ``BEGIN`` 后在同一读事务内读取两边同槽数据。
3. 每个快照携带台账单调版本 ``cluster_version`` 与唯一 ``snapshot_id``，
   可在测试/审计中核对时点。
4. 任一槽位的任一边库存读取被演练故障阻断或抛出 SQLite 错误时，
   该槽返回 ``status=pending_check`` 且三份名单为 ``null``（不编造），
   其余槽位照常返回。
"""
from __future__ import annotations

import json
import sqlite3
import threading
import time
import uuid
from pathlib import Path
from typing import Any

from . import __version__
from .config import NODE_ROLES, NODE_SOURCE, NODE_TARGET, replicate_key_delay
from .models import (
    BlockedKey,
    Health,
    InventoryEnvelope,
    KeyItem,
    KeyOperationResult,
    NodeStatus,
    Overview,
    SlotBulkResult,
    SlotCounts,
    SlotInventory,
    SlotSummary,
)
from .redis_slots import key_slot, validate_slot
from .seed import SEED_KEYS, seed_slot_plan
from .storage import (
    ControlStore,
    NodeStore,
    PairSnapshot,
    StoreUnavailable,
    now_iso,
    sha256_text,
)


class DrillError(Exception):
    """可预期的演练业务错误，路由层转成对应 HTTP 状态。"""

    def __init__(self, code: str, message: str, status_code: int = 400, extra: dict[str, Any] | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.status_code = status_code
        self.extra = extra or {}


class Drill:
    """双节点迁槽演练的门面（Facade）。一个实例对应一个数据目录。"""

    #: 整槽复制收敛校验的最大轮数（并发写入不停歇时的兜底，正常 1~2 轮即收敛）
    MAX_REPLICATE_ROUNDS = 100

    def __init__(self, data_dir: str | Path):
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.node_a = NodeStore(NODE_SOURCE, self.data_dir / "node-a.sqlite3")
        self.node_b = NodeStore(NODE_TARGET, self.data_dir / "node-b.sqlite3")
        self.control = ControlStore(self.data_dir / "control.sqlite3")
        self.lock = threading.RLock()
        # 复位代际：每次 reset 在锁内 +1。进行中的整槽复制在每个写步骤前
        # 核对代际，发现变化即中断，且不再触碰库存与台账。
        self._reset_epoch = 0
        # 测试用：在快照构建中插入延时（秒），默认关闭。
        self.debug_snapshot_delay = 0.0
        # 整槽复制每键之间的锁外延时（秒）：默认取环境变量
        # DRILL_REPLICATE_KEY_DELAY（演练慢放开关，通常为 0）。
        self.debug_replicate_key_delay = replicate_key_delay()

    # ------------------------------------------------------------------ lifecycle
    def close(self) -> None:
        self.node_a.close()
        self.node_b.close()
        self.control.close()

    def _store(self, node: str) -> NodeStore:
        if node == NODE_SOURCE:
            return self.node_a
        if node == NODE_TARGET:
            return self.node_b
        raise DrillError("unknown_node", f"未知节点 {node!r}，只支持 node-a / node-b", 422)

    def _seed_locked(self) -> dict[str, int]:
        for key, value in SEED_KEYS:
            slot = key_slot(key)
            self.node_a.put_key(slot, key, value, origin_node=NODE_SOURCE)
            self.control.upsert_slot(slot, state="source_owned")
        plan = seed_slot_plan()
        return {"seeded_keys": len(SEED_KEYS), "tracked_slots": len(plan)}

    def seed_if_empty(self) -> dict[str, int] | None:
        """启动时调用：两个库存都为空才灌种子（幂等）。"""
        with self.lock:
            if self.node_a.count_all() == 0 and self.node_b.count_all() == 0:
                return self._seed_locked()
            return None

    def seed(self) -> dict[str, int]:
        """幂等灌入/补齐样例键（不删除已有数据）。"""
        with self.lock:
            return self._seed_locked()

    def reset(self, reseed: bool = True) -> dict[str, Any]:
        """清空两个节点库存与台账、解除故障；``reseed=True`` 时重新灌样例。

        复位在锁内先递增复位代际 ``_reset_epoch``：进行中的整槽复制会在
        下一个写步骤发现代际已变，立即以 ``replication_interrupted`` 中断，
        且自复位完成起不再向库存或台账写入任何内容。
        """
        with self.lock:
            self._reset_epoch += 1
            self.node_a.reset_data()
            self.node_b.reset_data()
            self.control.reset()
            self.node_a.clear_faults()
            self.node_b.clear_faults()
            if not reseed:
                return {"reset": True, "reseeded": False}
            summary = self._seed_locked()
            return {"reset": True, **summary, "cluster_version": self.control.get_version()}

    # ------------------------------------------------------------------ admin data
    def add_key(self, key: str, value: str | None = None, node: str = NODE_SOURCE) -> dict[str, Any]:
        slot = key_slot(key)
        validate_slot(slot)
        if value is None:
            value = json.dumps(
                {"sample_key": key, "generated_at": now_iso()}, ensure_ascii=False, sort_keys=True
            )
        with self.lock:
            store = self._store(node)
            _inserted, changed = store.put_key(slot, key, value, origin_node=node)
            self.control.upsert_slot(slot, state=None)
            version = self.control.bump_version()
            event_id = self.control.record_event(
                action="add_key",
                result="inserted" if _inserted else ("updated" if changed else "unchanged"),
                version=version,
                slot=slot,
                key=key,
                detail={"node": node, "value_sha256": sha256_text(value)},
            )
            return {
                "event_id": event_id,
                "slot": slot,
                "key": key,
                "node": node,
                "inserted": _inserted,
                "cluster_version": version,
                "inventory_url": f"/api/inventory/slots/{slot}",
            }

    # ------------------------------------------------------------- migration steps
    def _op_result(
        self,
        slot: int,
        key: str,
        action: str,
        outcome: str,
        source_present: bool,
        target_present: bool,
        version: int,
        value_match: bool | None = None,
    ) -> KeyOperationResult:
        return KeyOperationResult(
            slot=slot,
            key=key,
            action=action,  # type: ignore[arg-type]
            outcome=outcome,
            source_present=source_present,
            target_present=target_present,
            value_match=value_match,
            cluster_version=version,
            inventory_url=f"/api/inventory/slots/{slot}",
        )

    def replicate_key(self, key: str) -> KeyOperationResult:
        """第一步：把键从源节点复制到目标节点。**不删源**，可重复执行。"""
        slot = key_slot(key)
        with self.lock:
            src = self.node_a.get_key(key)
            if src is None:
                tgt = self.node_b.get_key(key)
                self.control.record_event(
                    action="replicate",
                    result="blocked_source_missing",
                    version=self.control.get_version(),
                    slot=slot,
                    key=key,
                    detail={"target_present": tgt is not None},
                )
                raise DrillError(
                    "source_key_missing",
                    f"源节点 node-a 中不存在键 {key!r}；若已删源迁完，请直接清点目标槽位",
                    404,
                    {"key": key, "slot": slot, "target_present": tgt is not None},
                )

            tgt = self.node_b.get_key(key)
            value_match = tgt is not None and tgt.value_sha256 == src.value_sha256
            if tgt is not None and value_match:
                outcome = "already_replicated"
                version = self.control.get_version()
            else:
                self.node_b.put_key(slot, key, src.value, origin_node=NODE_SOURCE)
                outcome = "replicated" if tgt is None else "updated"
                self.control.mark_migration_started(slot)
                version = self.control.bump_version()

            self.control.record_event(
                action="replicate",
                result=outcome,
                version=version,
                slot=slot,
                key=key,
                detail={"value_sha256": src.value_sha256, "value_match": value_match},
            )
            result = self._op_result(
                slot,
                key,
                "replicate",
                outcome,
                source_present=True,  # 复制绝不删源
                target_present=True,
                version=version,
                value_match=value_match if tgt is not None else True,
            )
            return result

    def delete_source_key(self, key: str, require_value_match: bool = False) -> KeyOperationResult:
        """第二步：删除源节点上的键。守卫：目标端必须已有该键。"""
        slot = key_slot(key)
        with self.lock:
            src = self.node_a.get_key(key)
            if src is None:
                raise DrillError(
                    "source_key_missing",
                    f"源节点 node-a 中不存在键 {key!r}（可能已经删源）",
                    404,
                    {"key": key, "slot": slot},
                )

            tgt = self.node_b.get_key(key)
            if tgt is None:
                version = self.control.get_version()
                self.control.record_event(
                    action="delete_source",
                    result="blocked_target_missing",
                    version=version,
                    slot=slot,
                    key=key,
                    detail={"reason": "target has no key"},
                )
                raise DrillError(
                    "target_key_missing",
                    f"目标节点 node-b 尚无键 {key!r}：按演练规则“目标端有键才能删源”，"
                    "本次删源被拒绝，源键保持不变。请先调用复制步骤。",
                    409,
                    {"key": key, "slot": slot, "code": "target_key_missing"},
                )

            value_match = tgt.value_sha256 == src.value_sha256
            if require_value_match and not value_match:
                self.control.record_event(
                    action="delete_source",
                    result="blocked_value_mismatch",
                    version=self.control.get_version(),
                    slot=slot,
                    key=key,
                    detail={"source_sha256": src.value_sha256, "target_sha256": tgt.value_sha256},
                )
                raise DrillError(
                    "target_value_mismatch",
                    f"目标端虽有键 {key!r}，但 value 校验和与源端不一致；"
                    "已拒绝删源，请重新复制后再试。",
                    409,
                    {
                        "key": key,
                        "slot": slot,
                        "source_sha256": src.value_sha256,
                        "target_sha256": tgt.value_sha256,
                    },
                )

            self.node_a.delete_key(key)
            version = self.control.bump_version()
            remaining_source = self.node_a.count_slot(slot)
            if remaining_source == 0:
                self.control.mark_cutover(slot)
            self.control.record_event(
                action="delete_source",
                result="deleted",
                version=version,
                slot=slot,
                key=key,
                detail={"value_match": value_match, "source_keys_remaining_in_slot": remaining_source},
            )
            return self._op_result(
                slot,
                key,
                "delete_source",
                "deleted",
                source_present=False,
                target_present=True,
                version=version,
                value_match=value_match,
            )

    def _check_reset_epoch(self, epoch: int, slot: int, completed: int) -> None:
        """整槽复制写步骤的锁内前哨：复位代际已变 -> 报中断（不写台账）。"""
        if self._reset_epoch != epoch:
            raise DrillError(
                "replication_interrupted",
                f"槽 {slot} 的整槽复制被演练复位中断：复位前已复制 {completed} 个键，"
                "未完成的键已放弃；复位后的新现场请重新发起整槽复制。",
                409,
                {
                    "slot": slot,
                    "completed_keys": completed,
                    "interrupted_by": "drill_reset",
                },
            )

    def _slot_divergence_locked(self, slot: int) -> list[str]:
        """锁内调用：源端该槽中、目标端缺失或值校验和不一致的键名列表。"""
        divergent: list[str] = []
        for row in self.node_a.list_slot(slot):
            tgt = self.node_b.get_key(row.key)
            if tgt is None or tgt.value_sha256 != row.value_sha256:
                divergent.append(row.key)
        return divergent

    def _yield_between_keys(self) -> None:
        """整槽复制每键之间的锁外让出点：清点/他槽迁移/复位在此插入。"""
        if self.debug_replicate_key_delay > 0:
            time.sleep(self.debug_replicate_key_delay)
        else:
            time.sleep(0)  # 主动让出调度，等待中的线程得以进入临界区

    def replicate_slot(self, slot: int) -> SlotBulkResult:
        """整槽复制：源端该槽全部键复制到目标（分步操作的批量入口）。

        不再全程持锁：每个键的复制是独立的锁内临界区，键与键之间释放锁，
        因此清点、其他槽的迁移步骤与演练复位都能在整槽复制结束前完成。

        收敛语义：每轮复制后做一轮锁内校验 —— 若复制期间同槽键被改写/
        新增（写入先于复制完成生效），校验会发现目标端值已落后，随即再补
        一轮，直到“源端仍有的每个键在目标端都有同值副本”才返回成功。

        复位中断：复位会推进复位代际；本方法在每个写步骤前核对代际，
        发现已复位即抛 ``replication_interrupted``（409），不再写库存/台账。
        """
        validate_slot(slot)
        with self.lock:
            epoch = self._reset_epoch
        results: list[KeyOperationResult] = []
        blocked: list[BlockedKey] = []
        for _round in range(self.MAX_REPLICATE_ROUNDS):
            with self.lock:
                self._check_reset_epoch(epoch, slot, len(results))
                keys = [row.key for row in self.node_a.list_slot(slot)]
            for key in keys:
                # 代际核对与该键复制在同一临界区：复位无法插在两者之间，
                # 因此复位之后绝不会再有本次复制的写入落库。
                with self.lock:
                    self._check_reset_epoch(epoch, slot, len(results))
                    try:
                        results.append(self.replicate_key(key))
                    except DrillError as exc:
                        if exc.code != "source_key_missing":
                            raise
                        # 列键之后该键被并发删源（同槽写入先生效）：
                        # 它已不属于“源端仍有的键”，跳过不视为失败。
                        blocked.append(
                            BlockedKey(
                                key=key,
                                reason=exc.code,
                                message="复制期间该键已从源端删除（可能已被并发迁走），跳过",
                            )
                        )
                self._yield_between_keys()
            with self.lock:
                self._check_reset_epoch(epoch, slot, len(results))
                if not self._slot_divergence_locked(slot):
                    return SlotBulkResult(
                        slot=slot,
                        action="replicate_slot",
                        attempted=len(results) + len(blocked),
                        succeeded=results,
                        blocked=blocked,
                    )
        raise DrillError(
            "replication_not_converged",
            f"槽 {slot} 整槽复制 {self.MAX_REPLICATE_ROUNDS} 轮后仍未收敛"
            "（同槽写入过于频繁）；已复制的键保持有效，请稍后重试。",
            409,
            {"slot": slot, "completed_keys": len(results)},
        )

    def delete_source_slot(self, slot: int) -> SlotBulkResult:
        """整槽删源：逐键执行“目标有键才删”的守卫；未满足的键列入 blocked。"""
        validate_slot(slot)
        with self.lock:
            keys = [row.key for row in self.node_a.list_slot(slot)]
            succeeded: list[KeyOperationResult] = []
            blocked: list[BlockedKey] = []
            for key in keys:
                try:
                    succeeded.append(self.delete_source_key(key))
                except DrillError as exc:
                    if exc.code == "target_key_missing":
                        blocked.append(
                            BlockedKey(key=key, reason=exc.code, message=exc.message)
                        )
                    else:
                        raise
            return SlotBulkResult(
                slot=slot,
                action="delete_source_slot",
                attempted=len(keys),
                succeeded=succeeded,
                blocked=blocked,
            )

    # ------------------------------------------------------------- fault injection
    def _block_reason(self, slot: int) -> str | None:
        if self.node_a.node_read_fault:
            return "node_read_fault:node-a（演练注入：源节点库存读取不可核实）"
        if self.node_b.node_read_fault:
            return "node_read_fault:node-b（演练注入：目标节点库存读取不可核实）"
        if slot in self.node_a.slot_faults:
            return "slot_read_fault:node-a（演练注入：源端该槽库存无法核实）"
        if slot in self.node_b.slot_faults:
            return "slot_read_fault:node-b（演练注入：目标端该槽库存无法核实）"
        return None

    def apply_fault(
        self,
        scope: str,
        mode: str,
        slot: int | None = None,
        node: str | None = None,
        reason: str | None = None,
    ) -> dict[str, Any]:
        with self.lock:
            if mode == "clear":
                if scope == "node" and node is not None:
                    self._store(node).set_node_read_fault(False)
                elif scope == "slot" and slot is not None:
                    s = validate_slot(slot)
                    targets = [node] if node else [NODE_SOURCE, NODE_TARGET]
                    for n in targets:
                        self._store(n).unblock_slot(s)
                else:
                    self.node_a.clear_faults()
                    self.node_b.clear_faults()
                result = "cleared"
            else:
                if scope == "node":
                    n = node or NODE_TARGET
                    self._store(n).set_node_read_fault(True)
                else:
                    if slot is None:
                        raise DrillError(
                            "invalid_fault_request",
                            "scope='slot' 的故障注入必须指定 slot",
                            422,
                        )
                    s = validate_slot(slot)
                    n = node or NODE_TARGET
                    self._store(n).block_slot(s)
                result = "blocked"
            self.control.record_event(
                action="drill_fault",
                result=result,
                version=self.control.get_version(),
                slot=slot,
                key=None,
                detail={"scope": scope, "node": node, "reason": reason},
            )
            return self.fault_state()

    def fault_state(self) -> dict[str, Any]:
        return {
            "node-a": self.node_a.fault_state(),
            "node-b": self.node_b.fault_state(),
            "active_faults": self.active_faults(),
        }

    def active_faults(self) -> list[dict[str, Any]]:
        faults: list[dict[str, Any]] = []
        for store in (self.node_a, self.node_b):
            if store.node_read_fault:
                faults.append(
                    {"scope": "node", "node": store.node_id, "slot": None,
                     "reason": "simulated node read fault"}
                )
            for slot in sorted(store.slot_faults):
                faults.append(
                    {"scope": "slot", "node": store.node_id, "slot": slot,
                     "reason": "simulated per-slot read fault"}
                )
        return faults

    # ------------------------------------------------------------------ inventory
    def _tracked_slots_locked(self, snap: PairSnapshot) -> list[int]:
        slots: set[int] = {row["slot"] for row in self.control.all_slots()}
        slots.update(snap.read_slots(NODE_SOURCE))
        slots.update(snap.read_slots(NODE_TARGET))
        return sorted(s for s in slots if 0 <= s < 16384)

    @staticmethod
    def _derive_phase(source_total: int, target_total: int, registry: dict[str, Any] | None) -> str:
        if source_total == 0 and target_total == 0:
            return "empty"
        if source_total > 0 and target_total == 0:
            return "source_owned"
        if source_total == 0 and target_total > 0:
            return "target_owned"
        return "migrating"

    def _build_slot_inventory_locked(self, slot: int, snap: PairSnapshot) -> SlotInventory:
        registry = self.control.get_slot(slot)
        blocked_reason = self._block_reason(slot)
        if blocked_reason is not None:
            return SlotInventory(
                slot=slot,
                status="pending_check",
                phase=(registry or {}).get("state") if (registry or {}).get("state") in
                {"source_owned", "migrating", "target_owned"} else None,
                reason=blocked_reason,
            )

        try:
            source_rows = snap.read_slot(NODE_SOURCE, slot)
            target_rows = snap.read_slot(NODE_TARGET, slot)
        except sqlite3.Error as exc:  # 真实读库异常同样落到“待查”
            return SlotInventory(
                slot=slot,
                status="pending_check",
                phase=None,
                reason=f"sqlite_error:{type(exc).__name__}: {exc}",
            )
        except StoreUnavailable as exc:
            return SlotInventory(slot=slot, status="pending_check", phase=None, reason=str(exc))

        source_map = {row.key: row for row in source_rows}
        target_map = {row.key: row for row in target_rows}
        source_keys = set(source_map)
        target_keys = set(target_map)

        only_source = sorted(source_keys - target_keys)
        only_target = sorted(target_keys - source_keys)
        both = sorted(source_keys & target_keys)

        phase = self._derive_phase(len(source_rows), len(target_rows), registry)
        if self.debug_snapshot_delay:
            import time

            time.sleep(self.debug_snapshot_delay)

        return SlotInventory(
            slot=slot,
            status="ok",
            phase=phase,
            counts=SlotCounts(
                source_only=len(only_source),
                target_only=len(only_target),
                both=len(both),
                source_total=len(source_rows),
                target_total=len(target_rows),
            ),
            source_only=[KeyItem(**source_map[k].to_dict()) for k in only_source],
            target_only=[KeyItem(**target_map[k].to_dict()) for k in only_target],
            both=[KeyItem(**source_map[k].to_dict()) for k in both],
        )

    def inventory(self, slot: int | None = None) -> InventoryEnvelope:
        """同点清点：slot=None 清点全部已跟踪槽，否则只清点指定槽。"""
        with self.lock:
            if slot is not None:
                validate_slot(slot)
                requested_slots = [slot]
            else:
                requested_slots = None

            version = self.control.get_version()
            snapshot_id = "snap-" + uuid.uuid4().hex[:12]
            taken_at = now_iso()

            with PairSnapshot(self.node_a.path, self.node_b.path) as snap:
                snap.begin()
                if requested_slots is None:
                    slots = self._tracked_slots_locked(snap)
                else:
                    slots = requested_slots
                entries = [self._build_slot_inventory_locked(s, snap) for s in slots]
                snap.commit()

            return InventoryEnvelope(
                snapshot_id=snapshot_id,
                taken_at=taken_at,
                cluster_version=version,
                consistency="global_reentrant_lock + ATTACH dual-DB single read transaction",
                cluster_slots=16384,
                tracked_slot_count=len(entries),
                slots=entries,
            )

    # ------------------------------------------------------------------ views
    def slot_summaries(self) -> list[SlotSummary]:
        with self.lock:
            slots: set[int] = {r["slot"] for r in self.control.all_slots()}
            slots.update(self.node_a.list_slots())
            slots.update(self.node_b.list_slots())
            result: list[SlotSummary] = []
            for slot in sorted(slots):
                registry = self.control.get_slot(slot)
                reason = self._block_reason(slot)
                source_total = self.node_a.count_slot(slot)
                target_total = self.node_b.count_slot(slot)
                if reason is not None:
                    result.append(
                        SlotSummary(
                            slot=slot,
                            status="pending_check",
                            phase="empty",
                            reason=reason,
                            source_total=source_total,
                            target_total=target_total,
                            registry_state=(registry or {}).get("state"),
                            migration_started_at=(registry or {}).get("migration_started_at"),
                            cutover_at=(registry or {}).get("cutover_at"),
                        )
                    )
                else:
                    result.append(
                        SlotSummary(
                            slot=slot,
                            status="ok",
                            phase=self._derive_phase(source_total, target_total, registry),
                            source_total=source_total,
                            target_total=target_total,
                            registry_state=(registry or {}).get("state"),
                            migration_started_at=(registry or {}).get("migration_started_at"),
                            cutover_at=(registry or {}).get("cutover_at"),
                        )
                    )
            return result

    def list_keys(self, node: str, slot: int | None = None, key: str | None = None) -> list[dict[str, Any]]:
        store = self._store(node)
        if slot is not None:
            validate_slot(slot)
        return [row.to_dict() for row in store.list_keys(slot=slot, key=key)]

    def list_events(self, slot: int | None = None, key: str | None = None, limit: int = 200) -> list[dict[str, Any]]:
        return self.control.list_events(slot=slot, key=key, limit=limit)

    def health(self) -> Health:
        return Health(
            status="ok",
            service="redis-slot-migration-drill",
            version=__version__,
            data_dir=str(self.data_dir),
            cluster_version=self.control.get_version(),
        )

    def overview(self) -> Overview:
        with self.lock:
            nodes = {
                NODE_SOURCE: NodeStatus(
                    node=NODE_SOURCE,
                    role=NODE_ROLES[NODE_SOURCE],
                    db_path=str(self.node_a.path),
                    key_count=self.node_a.count_all(),
                    slot_count=len(self.node_a.list_slots()),
                    node_read_fault=self.node_a.node_read_fault,
                    blocked_slots=sorted(self.node_a.slot_faults),
                ),
                NODE_TARGET: NodeStatus(
                    node=NODE_TARGET,
                    role=NODE_ROLES[NODE_TARGET],
                    db_path=str(self.node_b.path),
                    key_count=self.node_b.count_all(),
                    slot_count=len(self.node_b.list_slots()),
                    node_read_fault=self.node_b.node_read_fault,
                    blocked_slots=sorted(self.node_b.slot_faults),
                ),
            }
            tracked = {r["slot"] for r in self.control.all_slots()}
            tracked.update(self.node_a.list_slots())
            tracked.update(self.node_b.list_slots())
            return Overview(
                service="redis-slot-migration-drill",
                version=__version__,
                cluster_slots=16384,
                data_dir=str(self.data_dir),
                cluster_version=self.control.get_version(),
                tracked_slot_count=len(tracked),
                nodes=nodes,
                active_faults=self.active_faults(),
            )
