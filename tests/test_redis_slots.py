"""CRC16 / 槽位计算测试（与 Redis 实现对齐）。"""
from __future__ import annotations

from app.redis_slots import CRC16_TABLE, crc16, key_slot, slot_payload, validate_slot


def test_crc16_standard_vector_xmodem() -> None:
    # Redis crc16 与 CRC-16/XMODEM 同表同初值："123456789" -> 0x31C3
    assert crc16(b"123456789") == 0x31C3


def test_known_redis_key_slots() -> None:
    # 公开的 Redis Cluster KEYSLOT 已知值，用于确认算法实现无误
    assert key_slot("foo") == 12182
    assert key_slot("hello") == 866
    assert key_slot("bar") == 5061


def test_table_has_256_entries_and_poly() -> None:
    assert len(CRC16_TABLE) == 256
    assert CRC16_TABLE[1] == 0x1021  # i=1: crc=0x0100 移位 8 次


def test_hash_tag_groups_keys_in_same_slot() -> None:
    keys = [
        "order:{batch-001}:meta",
        "order:{batch-001}:items",
        "order:{batch-001}:payment",
        "order:{batch-001}:shipping",
    ]
    slots = {key_slot(k) for k in keys}
    assert slots == {4877}
    # hash tag 抽取的是花括号内容
    assert slot_payload("order:{batch-001}:meta") == "batch-001"


def test_empty_or_malformed_tag_falls_back_to_whole_key() -> None:
    assert key_slot("a{}b") == crc16("a{}b") % 16384
    assert key_slot("no-closing-{tag") == crc16("no-closing-{tag") % 16384
    assert key_slot("{x}") == crc16("x") % 16384


def test_slot_range_validation() -> None:
    assert validate_slot(0) == 0
    assert validate_slot(16383) == 16383
    for bad in (-1, 16384, "1", 1.5, True):
        try:
            validate_slot(bad)  # type: ignore[arg-type]
        except ValueError:
            pass
        else:
            raise AssertionError(f"expected ValueError for slot={bad!r}")


def test_empty_key_rejected() -> None:
    import pytest

    with pytest.raises(ValueError):
        key_slot("")
