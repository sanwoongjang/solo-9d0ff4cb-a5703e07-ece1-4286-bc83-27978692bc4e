"""Redis Cluster 槽位计算：CRC16(key) % 16384，兼容 hash tag `{...}`。

算法与 Redis 源码 ``src/crc16.c`` 一致（CRC-16/XMODEM 变体：
多项式 0x1021、初值 0、不反射、不异或输出）。已用标准向量
``crc16(b"123456789") == 0x31C3`` 以及 Redis 常见键位
``KEYSLOT foo == 12182``、``KEYSLOT hello == 866`` 核对。
"""
from __future__ import annotations

SLOT_COUNT = 16384
CRC16_POLY = 0x1021


def _build_crc16_table() -> list[int]:
    table: list[int] = []
    for i in range(256):
        crc = i << 8
        for _ in range(8):
            if crc & 0x8000:
                crc = ((crc << 1) ^ CRC16_POLY) & 0xFFFF
            else:
                crc = (crc << 1) & 0xFFFF
        table.append(crc)
    return table


CRC16_TABLE = _build_crc16_table()


def crc16(data: bytes | str) -> int:
    """返回 Redis 使用的 CRC16（0..65535）。"""
    if isinstance(data, str):
        data = data.encode("utf-8")
    crc = 0
    for byte in data:
        crc = ((crc << 8) ^ CRC16_TABLE[((crc >> 8) ^ byte) & 0xFF]) & 0xFFFF
    return crc


def hash_tag(key: str) -> str | None:
    """提取 Redis hash tag：第一个 ``{`` 与之后第一个 ``}`` 之间的非空内容。

    规则与 Redis 一致：没有 ``{``、没有配对 ``}``、或 ``{`` 后立即 ``}``
    （空 tag）时，返回 None（此时对整个 key 计算槽位）。
    """
    start = key.find("{")
    if start == -1:
        return None
    end = key.find("}", start + 1)
    if end == -1 or end == start + 1:
        return None
    return key[start + 1 : end]


def slot_payload(key: str) -> str:
    """实际参与 CRC16 的字符串（hash tag 优先）。"""
    tag = hash_tag(key)
    return tag if tag is not None else key


def key_slot(key: str) -> int:
    """返回键所属的 Redis Cluster 槽号（0..16383）。"""
    if not isinstance(key, str) or not key:
        raise ValueError("key must be a non-empty string")
    return crc16(slot_payload(key)) % SLOT_COUNT


def validate_slot(slot: int) -> int:
    # 槽号是领域取值校验，类型错误与越界统一抛 ValueError（路由层由 422 约束兜底）
    if isinstance(slot, bool) or not isinstance(slot, int):
        raise ValueError("slot must be an integer")  # noqa: TRY004
    if not 0 <= slot < SLOT_COUNT:
        raise ValueError(f"slot must be in [0, {SLOT_COUNT - 1}], got {slot}")
    return slot
