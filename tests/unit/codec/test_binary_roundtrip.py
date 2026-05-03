"""Custom-binary roundtrip tests (TPRD §14.2 check 12 + width-selection coverage).

For every supported type and every width-selection boundary, encode + decode
and assert structural equality. This is the inverse-property test that
locks the §A1.1/§A1.3 algorithm pair.

[traces-to: TPRD-§14.2-check-12]
[traces-to: TPRD-§4.3.1-DataType-Tags]
[traces-to: TPRD-§4.3.1-getDataTypeINT64]
"""
from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from motadata_py_sdk.codec import (
    Encoder,
    pack_array,
    pack_map,
    unpack_array,
    unpack_map,
)

# ============================================================================
# §A1.2 width-selection boundaries — the 8-row table from TPRD §4.3.1
# ============================================================================


@pytest.mark.parametrize(
    ("value", "tag_name"),
    [
        # INT8 boundary: ±2^7
        (0, "INT8"),
        (1, "INT8"),
        (-1, "INT8"),
        (127, "INT8"),
        (-128, "INT8"),
        # INT16 boundary: ±2^15 (just past INT8)
        (128, "INT16"),
        (-129, "INT16"),
        (32767, "INT16"),
        (-32768, "INT16"),
        # INT24 boundary: ±2^23
        (32768, "INT24"),
        (-32769, "INT24"),
        (8_388_607, "INT24"),
        (-8_388_608, "INT24"),
        # INT32 boundary: ±2^31
        (8_388_608, "INT32"),
        (-8_388_609, "INT32"),
        (2_147_483_647, "INT32"),
        (-2_147_483_648, "INT32"),
        # INT40 boundary: ±2^39
        (2_147_483_648, "INT40"),
        (-2_147_483_649, "INT40"),
        ((1 << 39) - 1, "INT40"),
        (-(1 << 39), "INT40"),
        # INT48 boundary: ±2^47
        (1 << 39, "INT48"),
        (-(1 << 39) - 1, "INT48"),
        ((1 << 47) - 1, "INT48"),
        (-(1 << 47), "INT48"),
        # INT56 boundary: ±2^55
        (1 << 47, "INT56"),
        (-(1 << 47) - 1, "INT56"),
        ((1 << 55) - 1, "INT56"),
        (-(1 << 55), "INT56"),
        # INT64 boundary: ±2^63
        (1 << 55, "INT64"),
        (-(1 << 55) - 1, "INT64"),
        ((1 << 63) - 1, "INT64"),
        (-(1 << 63), "INT64"),
    ],
)
def test_int_width_selection_roundtrips(value: int, tag_name: str) -> None:
    """Every width-selection boundary roundtrips through CUSTOM encoder.

    `tag_name` is documentary — the assertion is structural roundtrip.
    """
    out = unpack_map(pack_map({"v": value}, Encoder.CUSTOM))
    assert out == {"v": value}, f"{tag_name} boundary {value} did not roundtrip"


# ============================================================================
# Per-type roundtrips
# ============================================================================


@pytest.mark.parametrize("encoder", [Encoder.CUSTOM, Encoder.MSGPACK])
@pytest.mark.parametrize(
    "data",
    [
        # scalars
        {"empty_str": ""},
        {"ascii": "hello"},
        {"unicode": "héllo wörld 🌍"},
        {"true_b": True},
        {"false_b": False},
        {"zero": 0},
        {"neg": -1},
        {"big": 1_234_567_890},
        {"f": 3.14159},
        {"f_neg": -2.71828},
        {"bytes_empty": b""},
        {"bytes_short": b"\x00\x01\x02\xff"},
        # nested
        {"list_empty": []},
        {"list_ints": [1, 2, 3]},
        {"list_mixed": [1, "two", 3.0, True]},
        {"map_empty": {}},
        {"map_nested": {"inner": {"k": "v"}}},
        # multi-field
        {"a": 1, "b": "two", "c": 3.0, "d": True, "e": None},
    ],
)
def test_per_type_roundtrip(data: dict[str, Any], encoder: Encoder) -> None:
    """Each type roundtrips identically under both CUSTOM and MSGPACK.

    [traces-to: TPRD-§14.2-check-12]
    """
    out = unpack_map(pack_map(data, encoder))
    assert out == data


# ============================================================================
# datetime / timedelta roundtrip (microsecond resolution per TPRD §4.3.4 quirk 4)
# ============================================================================


def test_datetime_utc_roundtrip_custom() -> None:
    """UTC datetime roundtrips at microsecond resolution under CUSTOM."""
    dt = datetime(2024, 1, 2, 15, 4, 5, 123456, tzinfo=UTC)
    out = unpack_map(pack_map({"ts": dt}, Encoder.CUSTOM))
    assert out["ts"] == dt


def test_timedelta_microsecond_roundtrip_custom() -> None:
    """timedelta roundtrips at microsecond resolution under CUSTOM (quirk 4)."""
    td = timedelta(seconds=42, microseconds=123456)
    out = unpack_map(pack_map({"d": td}, Encoder.CUSTOM))
    assert out["d"] == td


# ============================================================================
# Top-level array roundtrips
# ============================================================================


@pytest.mark.parametrize("encoder", [Encoder.CUSTOM, Encoder.MSGPACK])
@pytest.mark.parametrize(
    "data",
    [
        [],
        [1, 2, 3],
        ["a", "b"],
        [True, False, None],
        [{"k": "v"}, {"k2": 42}],
    ],
)
def test_array_roundtrip(data: list[Any], encoder: Encoder) -> None:
    """Top-level arrays roundtrip under both encoders."""
    out = unpack_array(pack_array(data, encoder))
    assert out == data


# ============================================================================
# Boundary length tests (top-level uint16 cap = 65535 per TPRD §4.3.4 quirk 1)
# ============================================================================


def test_top_level_array_at_uint16_cap_packs_and_unpacks() -> None:
    """A 65535-element array (the cap) packs and roundtrips."""
    data = [0] * 65535
    out = unpack_array(pack_array(data, Encoder.CUSTOM))
    assert out == data
    assert len(out) == 65535


def test_top_level_map_at_uint16_cap_packs_and_unpacks() -> None:
    """A 65535-entry map (the cap) packs and roundtrips."""
    data = {f"k{i}": i for i in range(65535)}
    out = unpack_map(pack_map(data, Encoder.CUSTOM))
    assert out == data
    assert len(out) == 65535


# ============================================================================
# Long-string field — STRING uint32 cap allows up to 2^32 - 1 bytes (per-field)
# ============================================================================


def test_string_field_well_below_uint32_cap_roundtrips() -> None:
    """A 1MiB string field roundtrips (well below the 2^32 STRING cap)."""
    big = "x" * (1024 * 1024)
    out = unpack_map(pack_map({"big": big}, Encoder.CUSTOM))
    assert out == {"big": big}
