"""Byte-exact fixture tests (TPRD §14.2 checks 13-17 + §4.3.1 worked examples).

These are the locked-at-design wire fixtures from algorithms.md §A1.4 and
TPRD §4.3.1. Any drift here is a wire-compat regression and a P0 BLOCKER.

[traces-to: TPRD-§4.3.1-pack-map]
[traces-to: TPRD-§4.3.1-pack-array]
[traces-to: TPRD-§14.2]
"""
from __future__ import annotations

import pytest

from motadata_py_sdk.codec import Encoder, pack_array, pack_map


@pytest.mark.parametrize(
    ("data", "encoder", "expected_hex", "tprd_check"),
    [
        # check 13: empty map CUSTOM
        ({}, Encoder.CUSTOM, "0000000f", "TPRD §14.2 check 13"),
        # check 17: single str->str map CUSTOM
        ({"k": "v"}, Encoder.CUSTOM, "0001000f01006b0c0100000076", "TPRD §14.2 check 17"),
        # check 15: empty map MSGPACK
        ({}, Encoder.MSGPACK, "0180", "TPRD §14.2 check 15"),
    ],
)
def test_pack_map_byte_fixture(
    data: dict[str, object], encoder: Encoder, expected_hex: str, tprd_check: str
) -> None:
    """pack_map produces the byte-exact wire fixture from TPRD §4.3.1."""
    actual_hex = pack_map(data, encoder).hex()
    assert actual_hex == expected_hex, (
        f"{tprd_check}: pack_map({data!r}, {encoder.name}) "
        f"expected {expected_hex} got {actual_hex}"
    )


@pytest.mark.parametrize(
    ("data", "encoder", "expected_hex", "tprd_check"),
    [
        # check 14: empty array CUSTOM
        ([], Encoder.CUSTOM, "0000000d", "TPRD §14.2 check 14"),
        # check 16: empty array MSGPACK
        ([], Encoder.MSGPACK, "0190", "TPRD §14.2 check 16"),
    ],
)
def test_pack_array_byte_fixture(
    data: list[object], encoder: Encoder, expected_hex: str, tprd_check: str
) -> None:
    """pack_array produces the byte-exact wire fixture from TPRD §4.3.1."""
    actual_hex = pack_array(data, encoder).hex()
    assert actual_hex == expected_hex, (
        f"{tprd_check}: pack_array({data!r}, {encoder.name}) "
        f"expected {expected_hex} got {actual_hex}"
    )


def test_custom_header_byte_is_zero() -> None:
    """Header byte for CUSTOM encoder is 0x00 (TPRD §4.3)."""
    assert pack_map({}, Encoder.CUSTOM)[0] == 0x00
    assert pack_array([], Encoder.CUSTOM)[0] == 0x00


def test_msgpack_header_byte_is_one() -> None:
    """Header byte for MSGPACK encoder is 0x01 (TPRD §4.3)."""
    assert pack_map({}, Encoder.MSGPACK)[0] == 0x01
    assert pack_array([], Encoder.MSGPACK)[0] == 0x01


def test_custom_pack_map_kv_layout_breakdown() -> None:
    """Decompose the {"k":"v"} fixture into its per-field structural pieces.

    Layout per TPRD §4.3.1 (after header byte):
        00       header CUSTOM
        01 00    uint16 LE count = 1
        0f       MAP tag (15)
        01 00    uint16 LE keylen = 1
        6b       key utf-8 byte ('k')
        0c       STRING tag (12)
        01 00 00 00  uint32 LE valuelen = 1
        76       value utf-8 byte ('v')
    """
    out = pack_map({"k": "v"}, Encoder.CUSTOM)
    assert out[0:1] == b"\x00"  # header
    assert out[1:3] == b"\x01\x00"  # count uint16 LE
    assert out[3:4] == b"\x0f"  # MAP tag
    assert out[4:6] == b"\x01\x00"  # keylen uint16 LE
    assert out[6:7] == b"k"  # key utf-8
    assert out[7:8] == b"\x0c"  # STRING tag
    assert out[8:12] == b"\x01\x00\x00\x00"  # valuelen uint32 LE
    assert out[12:13] == b"v"  # value utf-8
    assert len(out) == 13
