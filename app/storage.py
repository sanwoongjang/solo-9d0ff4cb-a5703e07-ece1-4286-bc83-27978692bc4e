"""SQLite 存储层。

- :class:`NodeStore`：一个逻辑节点的库存（node-a.sqlite3 / node-b.sqlite3），
  表 ``keys`` 存放“已归槽的样例键”。两个节点各一个独立数据库文件。
- :class:`ControlStore`：演练编排台账（control.sqlite3），记录槽位登记、
  单调版本号与复制/删源事件，供审计与时点核对。
- :class:`PairSnapshot`：清点时用**一条** SQLite 连接 ATTACH 两个节点库，
  在同一个读事务里读取同一槽位的两边名单，配合服务层全局锁保证
  “三份名单来自同一时点”。
"""
from __future__ import annotations

import hashlib
import sqlite3
import threading
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .config import NODE_SOURCE, NODE_TARGET


def now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds")


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


class StoreUnavailable(RuntimeError):
    """演练中模拟“某节点库存暂时无法核实”（读故障/槽位校验挂起）。"""

    def __init__(self, node: str, slot: int | None, reason: str):
        self.node = node
        self.slot = slot
        self.reason = reason
        scope = f"slot {slot}" if slot is not None else "node-wide"
        super().__init__(f"inventory of {node} ({scope}) unverifiable: {reason}")


@dataclass(frozen=True)
class KeyRow:
    key: str
    slot: int
    value: str
    value_sha256: str
    origin_node: str
    created_at: str
    updated_at: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


KEY_COLUMNS = (
    "key",
    "slot",
    "value",
    "value_sha256",
    "origin_node",
    "created_at",
    "updated_at",
)


class NodeStore:
    """单个节点的 SQLite 键库存。线程安全（自带可重入锁）。"""

    def __init__(self, node_id: str, path: str | Path):
        self.node_id = node_id
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(self.path), check_same_thread=False, timeout=15)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("PRAGMA busy_timeout=15000")
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS keys (
                key           TEXT PRIMARY KEY,
                slot          INTEGER NOT NULL,
                value         TEXT NOT NULL,
                value_sha256  TEXT NOT NULL,
                origin_node   TEXT NOT NULL,
                created_at    TEXT NOT NULL,
                updated_at    TEXT NOT NULL
            )
            """
        )
        self._conn.execute("CREATE INDEX IF NOT EXISTS idx_keys_slot ON keys(slot)")
        self._conn.commit()

        # —— 演练故障开关：用于制造“没法核实的槽” ——
        self.node_read_fault = False
        self.slot_faults: set[int] = set()

    # ------------------------------------------------------------------ basic
    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _check_readable(self, slot: int | None) -> None:
        if self.node_read_fault:
            raise StoreUnavailable(self.node_id, slot, "simulated node read fault")
        if slot is not None and slot in self.slot_faults:
            raise StoreUnavailable(self.node_id, slot, "simulated per-slot read fault")

    # ------------------------------------------------------------- fault drill
    def set_node_read_fault(self, enabled: bool) -> None:
        with self._lock:
            self.node_read_fault = bool(enabled)

    def block_slot(self, slot: int) -> None:
        with self._lock:
            self.slot_faults.add(int(slot))

    def unblock_slot(self, slot: int) -> None:
        with self._lock:
            self.slot_faults.discard(int(slot))

    def clear_faults(self) -> None:
        with self._lock:
            self.node_read_fault = False
            self.slot_faults.clear()

    def fault_state(self) -> dict[str, Any]:
        with self._lock:
            return {
                "node": self.node_id,
                "node_read_fault": self.node_read_fault,
                "blocked_slots": sorted(self.slot_faults),
            }

    # ------------------------------------------------------------------- write
    def put_key(
        self,
        slot: int,
        key: str,
        value: str,
        origin_node: str | None = None,
    ) -> tuple[bool, bool]:
        """插入或更新一个键。返回 ``(inserted, value_changed)``。"""
        ts = now_iso()
        digest = sha256_text(value)
        origin = origin_node or self.node_id
        with self._lock:
            row = self._conn.execute(
                "SELECT value_sha256 FROM keys WHERE key = ?", (key,)
            ).fetchone()
            if row is None:
                self._conn.execute(
                    """
                    INSERT INTO keys (key, slot, value, value_sha256, origin_node,
                                      created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (key, slot, value, digest, origin, ts, ts),
                )
                self._conn.commit()
                return True, True
            changed = row["value_sha256"] != digest
            self._conn.execute(
                """
                UPDATE keys
                   SET slot = ?, value = ?, value_sha256 = ?, origin_node = ?,
                       updated_at = ?
                 WHERE key = ?
                """,
                (slot, value, digest, origin, ts, key),
            )
            self._conn.commit()
            return False, changed

    def delete_key(self, key: str) -> bool:
        """删除键，返回是否确实删除了一行。"""
        with self._lock:
            cur = self._conn.execute("DELETE FROM keys WHERE key = ?", (key,))
            self._conn.commit()
            return cur.rowcount > 0

    def reset_data(self) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM keys")
            self._conn.commit()

    # -------------------------------------------------------------------- read
    @staticmethod
    def _row_to_key(row: sqlite3.Row) -> KeyRow:
        return KeyRow(**{c: row[c] for c in KEY_COLUMNS})

    def get_key(self, key: str, *, check_fault: bool = False) -> KeyRow | None:
        with self._lock:
            row = self._conn.execute(
                f"SELECT {', '.join(KEY_COLUMNS)} FROM keys WHERE key = ?", (key,)
            ).fetchone()
            return self._row_to_key(row) if row else None

    def list_slot(self, slot: int, *, check_fault: bool = True) -> list[KeyRow]:
        if check_fault:
            self._check_readable(slot)
        with self._lock:
            rows = self._conn.execute(
                f"SELECT {', '.join(KEY_COLUMNS)} FROM keys WHERE slot = ? ORDER BY key",
                (slot,),
            ).fetchall()
            return [self._row_to_key(r) for r in rows]

    def list_slots(self) -> list[int]:
        with self._lock:
            rows = self._conn.execute("SELECT DISTINCT slot FROM keys ORDER BY slot").fetchall()
            return [int(r["slot"]) for r in rows]

    def list_keys(self, slot: int | None = None, key: str | None = None) -> list[KeyRow]:
        sql = f"SELECT {', '.join(KEY_COLUMNS)} FROM keys"
        clauses: list[str] = []
        params: list[Any] = []
        if slot is not None:
            clauses.append("slot = ?")
            params.append(slot)
        if key is not None:
            clauses.append("key = ?")
            params.append(key)
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY slot, key"
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
            return [self._row_to_key(r) for r in rows]

    def count_slot(self, slot: int) -> int:
        with self._lock:
            row = self._conn.execute("SELECT COUNT(*) AS n FROM keys WHERE slot = ?", (slot,)).fetchone()
            return int(row["n"])

    def count_all(self) -> int:
        with self._lock:
            row = self._conn.execute("SELECT COUNT(*) AS n FROM keys").fetchone()
            return int(row["n"])


class PairSnapshot:
    """跨两个节点库的单事务读快照。

    用法::

        with PairSnapshot(path_a, path_b) as snap:
            snap.begin()
            a = snap.read_slot(NODE_SOURCE, slot)
            b = snap.read_slot(NODE_TARGET, slot)
            snap.commit()

    连接以 ``isolation_level=None``（自动提交）打开，由我们显式 ``BEGIN``，
    保证同一次清点中的全部 SELECT 落在同一个读事务里。
    """

    def __init__(self, path_a: str | Path, path_b: str | Path):
        self.path_a = Path(path_a)
        self.path_b = Path(path_b)
        self._conn: sqlite3.Connection | None = None

    def __enter__(self) -> PairSnapshot:  # noqa: PYI034
        conn = sqlite3.connect(str(self.path_a), timeout=15, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=15000")
        # 路径由本服务控制（数据目录），仍做 SQL 字面量转义以防万一。
        conn.execute(f"ATTACH DATABASE {_sql_string(str(self.path_b))} AS node_b")
        self._conn = conn
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        assert self._conn is not None
        try:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
        finally:
            self._conn.close()
            self._conn = None

    @property
    def conn(self) -> sqlite3.Connection:
        if self._conn is None:
            raise RuntimeError("PairSnapshot used outside of context manager")
        return self._conn

    def begin(self) -> None:
        self.conn.execute("BEGIN")

    def commit(self) -> None:
        if self.conn.in_transaction:
            self.conn.execute("COMMIT")

    def rollback(self) -> None:
        if self.conn.in_transaction:
            self.conn.execute("ROLLBACK")

    def _schema(self, node: str) -> str:
        if node == NODE_SOURCE:
            return "main"
        if node == NODE_TARGET:
            return "node_b"
        raise ValueError(f"unknown node: {node}")

    def read_slot(self, node: str, slot: int) -> list[KeyRow]:
        schema = self._schema(node)
        rows = self.conn.execute(
            f"SELECT {', '.join(KEY_COLUMNS)} FROM {schema}.keys "
            "WHERE slot = ? ORDER BY key",
            (slot,),
        ).fetchall()
        return [NodeStore._row_to_key(r) for r in rows]

    def read_slots(self, node: str) -> list[int]:
        schema = self._schema(node)
        rows = self.conn.execute(
            f"SELECT DISTINCT slot FROM {schema}.keys ORDER BY slot"
        ).fetchall()
        return [int(r["slot"]) for r in rows]


def _sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


class ControlStore:
    """演练台账：版本号、槽位登记、事件流水（独立 control.sqlite3）。"""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(self.path), check_same_thread=False, timeout=15)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA busy_timeout=15000")
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS meta (
                key   TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS slot_registry (
                slot                 INTEGER PRIMARY KEY,
                source_node          TEXT NOT NULL,
                target_node          TEXT NOT NULL,
                state                TEXT NOT NULL,
                migration_started_at TEXT,
                cutover_at           TEXT,
                note                 TEXT,
                updated_at           TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS events (
                id        INTEGER PRIMARY KEY AUTOINCREMENT,
                ts        TEXT NOT NULL,
                slot      INTEGER,
                key       TEXT,
                action    TEXT NOT NULL,
                result    TEXT NOT NULL,
                version   INTEGER NOT NULL DEFAULT 0,
                detail    TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_events_slot ON events(slot);
            CREATE INDEX IF NOT EXISTS idx_events_key ON events(key);
            """
        )
        self._conn.execute(
            "INSERT INTO meta(key, value) VALUES ('cluster_version', '0') "
            "ON CONFLICT(key) DO NOTHING"
        )
        self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # ------------------------------------------------------------------ meta
    def get_version(self) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT CAST(value AS INTEGER) AS v FROM meta WHERE key = 'cluster_version'"
            ).fetchone()
            return int(row["v"]) if row else 0

    def bump_version(self) -> int:
        with self._lock:
            self._conn.execute(
                "UPDATE meta SET value = CAST(value AS INTEGER) + 1 WHERE key = 'cluster_version'"
            )
            self._conn.commit()
            return self.get_version()

    def reset(self) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM events")
            self._conn.execute("DELETE FROM slot_registry")
            self._conn.execute(
                "UPDATE meta SET value = '0' WHERE key = 'cluster_version'"
            )
            self._conn.commit()

    # ------------------------------------------------------------ slot registry
    def upsert_slot(
        self,
        slot: int,
        source_node: str = NODE_SOURCE,
        target_node: str = NODE_TARGET,
        state: str | None = "source_owned",
        note: str | None = None,
        *,
        mark_started: bool = False,
        mark_cutover: bool = False,
    ) -> None:
        ts = now_iso()
        effective_state = state or "source_owned"
        with self._lock:
            row = self._conn.execute(
                "SELECT slot, migration_started_at, cutover_at, state FROM slot_registry WHERE slot = ?",
                (slot,),
            ).fetchone()
            if row is None:
                self._conn.execute(
                    """
                    INSERT INTO slot_registry
                        (slot, source_node, target_node, state,
                         migration_started_at, cutover_at, note, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        slot,
                        source_node,
                        target_node,
                        effective_state,
                        ts if mark_started else None,
                        ts if mark_cutover else None,
                        note,
                        ts,
                    ),
                )
            else:
                started = row["migration_started_at"]
                cutover = row["cutover_at"]
                new_state = state
                if mark_started and started is None:
                    started = ts
                if mark_cutover:
                    cutover = ts
                    new_state = "target_owned"
                self._conn.execute(
                    """
                    UPDATE slot_registry
                       SET source_node = ?,
                           target_node = ?,
                           state = COALESCE(?, state),
                           migration_started_at = ?,
                           cutover_at = ?,
                           note = COALESCE(?, note),
                           updated_at = ?
                     WHERE slot = ?
                    """,
                    (
                        source_node,
                        target_node,
                        new_state,
                        started,
                        cutover,
                        note,
                        ts,
                        slot,
                    ),
                )
            self._conn.commit()

    def mark_migration_started(self, slot: int) -> None:
        self.upsert_slot(slot, state="migrating", mark_started=True)

    def mark_cutover(self, slot: int) -> None:
        self.upsert_slot(slot, state="target_owned", mark_cutover=True)

    def get_slot(self, slot: int) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM slot_registry WHERE slot = ?", (slot,)
            ).fetchone()
            return dict(row) if row else None

    def all_slots(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM slot_registry ORDER BY slot"
            ).fetchall()
            return [dict(r) for r in rows]

    # ------------------------------------------------------------------ events
    def record_event(
        self,
        action: str,
        result: str,
        version: int,
        slot: int | None = None,
        key: str | None = None,
        detail: dict[str, Any] | None = None,
    ) -> int:
        import json

        with self._lock:
            cur = self._conn.execute(
                """
                INSERT INTO events (ts, slot, key, action, result, version, detail)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    now_iso(),
                    slot,
                    key,
                    action,
                    result,
                    version,
                    json.dumps(detail or {}, ensure_ascii=False, sort_keys=True),
                ),
            )
            self._conn.commit()
            return int(cur.lastrowid)

    def list_events(
        self,
        slot: int | None = None,
        key: str | None = None,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        import json

        clauses: list[str] = []
        params: list[Any] = []
        if slot is not None:
            clauses.append("slot = ?")
            params.append(slot)
        if key is not None:
            clauses.append("key = ?")
            params.append(key)
        sql = "SELECT * FROM events"
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY id DESC LIMIT ?"
        params.append(max(1, min(int(limit), 1000)))
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
            out: list[dict[str, Any]] = []
            for r in rows:
                item = dict(r)
                if item.get("detail"):
                    try:
                        item["detail"] = json.loads(item["detail"])
                    except json.JSONDecodeError:
                        pass
                out.append(item)
            return out
