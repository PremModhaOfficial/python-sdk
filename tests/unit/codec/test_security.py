"""Security / adversarial-input tests for codec (TPRD §14.2 checks 18-24, SEC-2/SEC-7).

Validates that crafted msgpack frames declaring oversized arrays/maps/strings
get rejected before pre-allocation OOM, and that custom-binary truncation /
malformed payloads fail closed with `ErrUnpackFailed`.

The cross-language SEC-7 finding (H5-rev-3 D3 iter 2) is enforced here:
msgpack-python raises `ValueError` (NOT `UnpackException`) on cap violations;
the facade must catch it.

[traces-to: TPRD-§14.2-check-22 §14.2-check-23 §14.2-check-24]
[traces-to: TPRD-§4.3.2-msgpack-DoS-safety §SEC-7]
"""
from __future__ import annotations

import struct

import msgpack
import pytest

from motadata_py_sdk.codec import (
    DEFAULT_MAX_ARRAY_LEN,
    DEFAULT_MAX_STR_LEN,
    Encoder,
    ErrDataTooLarge,
    ErrUnpackFailed,
    ErrUnsupportedDataType,
    ErrValueOutOfRange,
    msgpack_unpack_safe,
    pack_array,
    pack_map,
    unpack_array,
    unpack_map,
)

# ============================================================================
# Custom binary: truncation + malformed (TPRD §14.2 checks 19, 20)
# ============================================================================


def test_empty_bytes_is_unpack_failed() -> None:
    """Empty input → ErrUnpackFailed (TPRD §14.2 check 19)."""
    with pytest.raises(ErrUnpackFailed):
        unpack_map(b"")
    with pytest.raises(ErrUnpackFailed):
        unpack_array(b"")


def test_truncated_map_count_one_short_body() -> None:
    """count=1 declared, body cuts off → ErrUnpackFailed (TPRD §14.2 check 20)."""
    # Header + count=1 + MAP tag + (no key/value bytes)
    truncated = b"\x00\x01\x00\x0f"
    with pytest.raises(ErrUnpackFailed):
        unpack_map(truncated)


def test_truncated_string_value() -> None:
    """STRING tag declares 100 bytes but only 5 follow → ErrUnpackFailed."""
    # Header + count=1 + MAP tag + keylen=1 + 'k' + STRING tag + length=100 + 'short'
    bad = b"\x00\x01\x00\x0f\x01\x00k\x0c" + struct.pack("<I", 100) + b"short"
    with pytest.raises(ErrUnpackFailed):
        unpack_map(bad)


def test_unknown_value_tag_raises_unpack_failed() -> None:
    """An unrecognized type tag (e.g., 0xFE) raises ErrUnpackFailed."""
    # Header + count=1 + MAP tag + keylen=1 + 'k' + bogus tag 0xFE
    bad = b"\x00\x01\x00\x0f\x01\x00k\xfe"
    with pytest.raises(ErrUnpackFailed):
        unpack_map(bad)


def test_malformed_utf8_in_key_raises_unpack_failed() -> None:
    """A keylen-prefixed sequence of non-UTF-8 bytes raises ErrUnpackFailed."""
    # Header + count=1 + MAP tag + keylen=2 + invalid utf-8 (\xff\xfe is not a valid utf-8 start)
    bad = b"\x00\x01\x00\x0f\x02\x00\xff\xfe\x0c\x00\x00\x00\x00"
    with pytest.raises(ErrUnpackFailed):
        unpack_map(bad)


# ============================================================================
# Pack-time validation (TPRD §14.2 checks 21, 22, 23, 24)
# ============================================================================


def test_non_string_map_key_raises_unsupported_data_type() -> None:
    """TPRD §14.2 check 21: non-string dict key → ErrUnsupportedDataType."""
    with pytest.raises(ErrUnsupportedDataType):
        pack_map({42: "v"}, Encoder.CUSTOM)  # type: ignore[dict-item]


def test_top_level_array_above_uint16_cap_raises_data_too_large() -> None:
    """TPRD §14.2 check 22: 65536-element array → ErrDataTooLarge."""
    with pytest.raises(ErrDataTooLarge):
        pack_array([0] * 65536, Encoder.CUSTOM)


def test_top_level_map_above_uint16_cap_raises_data_too_large() -> None:
    """65536-entry map → ErrDataTooLarge (uint16 wire cap)."""
    big = {f"k{i}": i for i in range(65536)}
    with pytest.raises(ErrDataTooLarge):
        pack_map(big, Encoder.CUSTOM)


def test_key_above_uint16_cap_raises_data_too_large() -> None:
    """TPRD §14.2 check 23: 65536-byte key → ErrDataTooLarge (uint16 wire cap)."""
    huge_key = "a" * 65536
    with pytest.raises(ErrDataTooLarge):
        pack_map({huge_key: "v"}, Encoder.CUSTOM)


def test_int_above_int64_max_raises_value_out_of_range() -> None:
    """TPRD §14.2 check 24: int(2**63) → ErrValueOutOfRange."""
    with pytest.raises(ErrValueOutOfRange):
        pack_map({"v": 1 << 63}, Encoder.CUSTOM)


def test_int_below_int64_min_raises_value_out_of_range() -> None:
    """int(-2**63 - 1) → ErrValueOutOfRange (the negative boundary)."""
    with pytest.raises(ErrValueOutOfRange):
        pack_map({"v": -(1 << 63) - 1}, Encoder.CUSTOM)


def test_unsupported_python_type_raises_unsupported_data_type() -> None:
    """A Python type with no DataType mapping → ErrUnsupportedDataType."""
    class Custom:
        pass

    with pytest.raises(ErrUnsupportedDataType):
        pack_map({"x": Custom()}, Encoder.CUSTOM)


# ============================================================================
# msgpack DoS cap enforcement (SEC-2 + SEC-7)
# ============================================================================


def test_msgpack_array_above_cap_raises_value_error_at_low_level() -> None:
    """SEC-7 finding: msgpack-python raises plain ValueError on cap breach.

    Crafted array32 declares 1M entries (well above DEFAULT_MAX_ARRAY_LEN=64K).
    The bare wrapper exposes the ValueError; the facade catches and re-raises
    as ErrUnpackFailed (next test).
    """
    # array32 prefix: 0xdd + uint32 BE count
    crafted = b"\xdd" + struct.pack(">I", 1_000_000)
    with pytest.raises(ValueError):
        msgpack_unpack_safe(crafted)


def test_msgpack_array_above_cap_via_facade_raises_unpack_failed() -> None:
    """SEC-7 fix: facade catches ValueError → ErrUnpackFailed."""
    crafted = b"\x01\xdd" + struct.pack(">I", 1_000_000)  # MSGPACK header + array32 spoof
    with pytest.raises(ErrUnpackFailed):
        unpack_map(crafted)


def test_msgpack_map_above_cap_via_facade_raises_unpack_failed() -> None:
    """map32 declaring 1M entries → ErrUnpackFailed via facade."""
    crafted = b"\x01\xdf" + struct.pack(">I", 1_000_000)  # MSGPACK header + map32
    with pytest.raises(ErrUnpackFailed):
        unpack_map(crafted)


def test_msgpack_str_above_cap_via_facade_raises_unpack_failed() -> None:
    """str32 declaring 4 MiB+ → ErrUnpackFailed via facade."""
    crafted = b"\x01\xdb" + struct.pack(">I", DEFAULT_MAX_STR_LEN + 1)  # MSGPACK + str32
    with pytest.raises(ErrUnpackFailed):
        unpack_map(crafted)


def test_msgpack_truncated_payload_via_facade_raises_unpack_failed() -> None:
    """msgpack truncated mid-payload → ErrUnpackFailed (UnpackException path)."""
    # MSGPACK header + valid map header (fixmap-1) but no key/value
    crafted = b"\x01\x81"
    with pytest.raises(ErrUnpackFailed):
        unpack_map(crafted)


def test_msgpack_garbage_bytes_via_facade_raises_unpack_failed() -> None:
    """Random garbage under MSGPACK header → ErrUnpackFailed."""
    crafted = b"\x01\xc1\xc1\xc1\xc1"  # 0xc1 is reserved/never-used in msgpack
    with pytest.raises(ErrUnpackFailed):
        unpack_map(crafted)


# ============================================================================
# msgpack-python's actual cap-error type (SEC-7 documentation lock)
# ============================================================================


def test_msgpack_unpack_safe_raises_value_error_not_unpack_exception() -> None:
    """LOCK: msgpack-python raises ValueError on cap violations, not
    UnpackException. SEC-7 H5-rev-3 D3 iter 2 finding. If this test fails on
    a future msgpack version, the facade except clause may need updating."""
    crafted = b"\xdd" + struct.pack(">I", DEFAULT_MAX_ARRAY_LEN + 1)
    with pytest.raises(ValueError) as ei:
        msgpack_unpack_safe(crafted)
    # Must NOT be an UnpackException (sub-exception classes are checked
    # explicitly to catch a future regression where msgpack changes its API).
    assert not isinstance(ei.value, msgpack.exceptions.UnpackException), (
        "msgpack version may have changed cap-violation exception type — "
        "review codec/_facade.py except clause"
    )
