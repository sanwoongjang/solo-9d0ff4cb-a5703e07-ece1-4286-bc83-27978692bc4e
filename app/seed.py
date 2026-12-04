"""演练用样例键。

数据刻意覆盖三类分布：
1. 带 hash tag 的键组（同一 ``{tag}`` 落在同一槽，便于整槽演练）；
2. 普通业务键（各自散列到不同槽）；
3. 运维类键（限流、锁、配置、排行榜）。

初始时所有样例键都只存在于源节点 node-a 的库存中，
对应“扩容前槽位归源节点持有”的现场。
"""
from __future__ import annotations

from .redis_slots import key_slot

# (key, value) —— value 为字符串（演练中按不透明载荷复制，另算 sha256 校验）
SEED_KEYS: list[tuple[str, str]] = [
    # 订单批次 001：4 个键共享 hash tag -> 同一槽
    ("order:{batch-001}:meta", '{"order_id":"batch-001","status":"paid","amount":19900}'),
    ("order:{batch-001}:items", '[{"sku":"SKU-A1","qty":2},{"sku":"SKU-B7","qty":1}]'),
    ("order:{batch-001}:payment", '{"channel":"alipay","txn":"P20261203001","paid_at":"2026-12-03T09:12:00Z"}'),
    ("order:{batch-001}:shipping", '{"carrier":"sf","tracking":"SF1234567890","eta":"2026-12-05"}'),
    # 订单批次 002：2 个键共享 hash tag -> 另一槽
    ("order:{batch-002}:meta", '{"order_id":"batch-002","status":"created","amount":8600}'),
    ("order:{batch-002}:items", '[{"sku":"SKU-C3","qty":1}]'),
    # 购物车：普通键，分散到不同槽
    ("cart:user:1001", '{"items":[{"sku":"SKU-A1","qty":1}],"updated":1733200000}'),
    ("cart:user:1002", '{"items":[{"sku":"SKU-D9","qty":3}],"updated":1733200100}'),
    ("cart:user:1003", '{"items":[],"updated":1733200200}'),
    # 会话
    ("session:u:1001", '{"uid":1001,"role":"viewer","ttl":1800}'),
    ("session:u:1002", '{"uid":1002,"role":"admin","ttl":1800}'),
    # 商品缓存
    ("cache:product:88", '{"id":88,"name":"机械键盘","price":49900,"stock":120}'),
    ("cache:product:99", '{"id":99,"name":"4K 显示器","price":219900,"stock":34}'),
    # 限流计数
    ("rate-limit:ip:10.0.0.7", '{"window":"2026-12-03T09:00","count":42}'),
    ("rate-limit:ip:10.0.0.8", '{"window":"2026-12-03T09:00","count":7}'),
    # 排行榜
    ("leaderboard:global:daily", '{"board":"daily","top":[{"uid":7,"score":9900}]}'),
    ("leaderboard:global:weekly", '{"board":"weekly","top":[{"uid":3,"score":8800}]}'),
    # 分布式锁 / 配置 / 队列 / 统计
    ("lock:job:reindex", '{"holder":"worker-2","acquired_at":"2026-12-03T08:00:00Z"}'),
    ("config:feature-flags", '{"new_checkout":true,"slot_drill":true}'),
    ("queue:mail:send", '{"pending":13,"dlq":0}'),
    ("stats:pv:2026-12-03", '{"pv":102400,"uv":18320}'),
]


def seed_slot_plan() -> dict[int, list[str]]:
    """返回种子数据按槽分组的计划（slot -> keys）。"""
    plan: dict[int, list[str]] = {}
    for key, _value in SEED_KEYS:
        plan.setdefault(key_slot(key), []).append(key)
    return dict(sorted(plan.items()))
