"""Custom binary codec — byte-exact pack/unpack per TPRD §4.3.1 + algorithms.md §A1.

Wire layout (top-level map, after the header byte):
    uint16 LE count | tag=Map(0x0F) | <count> pairs
    each pair: uint16 LE keylen | UTF-8 key bytes | tag | value bytes

Top-level array layout:
    uint16 LE count | tag=Array(0x0D) | <count> elements
    each element: tag | value bytes

Caps (uint16 / uint32) are enforced before the on-wire write; over-cap
inputs raise `ErrDataTooLarge` per TPRD §4.3.4 quirk 1.

[traces-to: TPRD-§4.3.1-pack-map]
[traces-to: TPRD-§4.3.1-unpack-map]
[traces-to: TPRD-§4.3.1-pack-array]
[traces-to: TPRD-§4.3.1-unpack-array]
"""
from __future__ import annotations

import struct
from datetime import UTC, datetime, timedelta
from typing import Any, Final

from ._encoder import (
    _MAX_INT64,
    _MAX_UINT16,
    _MAX_UINT32,
    _MIN_INT64,
    DataType,
)
from ._errors import (
    ErrDataTooLarge,
    ErrUnsupportedDataType,
    ErrValueOutOfRange,
)

# ----- struct format prefab (module-level constants — no per-call alloc) -----

_PACK_U16_LE: Final = struct.Struct("<H").pack
_PACK_U32_LE: Final = struct.Struct("<I").pack
_PACK_I8_LE: Final = struct.Struct("<b").pack
_PACK_I16_LE: Final = struct.Struct("<h").pack
_PACK_I32_LE: Final = struct.Struct("<i").pack
_PACK_I64_LE: Final = struct.Struct("<q").pack
_PACK_F64_LE: Final = struct.Struct("<d").pack

_UNPACK_U16_LE = struct.Struct("<H").unpack_from
_UNPACK_U32_LE = struct.Struct("<I").unpack_from
_UNPACK_I8_LE = struct.Struct("<b").unpack_from
_UNPACK_I16_LE = struct.Struct("<h").unpack_from
_UNPACK_I32_LE = struct.Struct("<i").unpack_from
_UNPACK_I64_LE = struct.Struct("<q").unpack_from
_UNPACK_F32_LE = struct.Struct("<f").unpack_from
_UNPACK_F64_LE = struct.Struct("<d").unpack_from

# ----- width-selection boundaries (mirror Go getDataTypeINT64) -----
# Boundaries: ±2^7 -> INT8, ±2^15 -> INT16, ±2^23 -> INT24, ±2^31 -> INT32,
#             ±2^39 -> INT40, ±2^47 -> INT48, ±2^55 -> INT56, else INT64.

_BOUND_INT8: Final[int] = 1 << 7
_BOUND_INT16: Final[int] = 1 << 15
_BOUND_INT24: Final[int] = 1 << 23
_BOUND_INT32: Final[int] = 1 << 31
_BOUND_INT40: Final[int] = 1 << 39
_BOUND_INT48: Final[int] = 1 << 47
_BOUND_INT56: Final[int] = 1 << 55
_BOUND_INT64: Final[int] = 1 << 63

# RFC3339Nano format string for datetime fields (mirror Go time.RFC3339Nano).
# Python's strftime cannot emit nanos (timedelta is microsecond-precision),
# so DATETIME serialization uses microsecond resolution; this is a documented
# lossy boundary per TPRD §4.3.4 quirk 4.
_RFC3339_FORMAT: Final[str] = "%Y-%m-%dT%H:%M:%S.%f%z"


# ============================================================================
# pack helpers
# ============================================================================


def _encode_int_value(v: int) -> tuple[int, bytes]:
    """Select the smallest signed-int width that fits + LE-encode v.

    Mirrors Go's `getDataTypeINT64` width-selection table. The width is keyed
    on `abs(v)` against signed-int boundaries.

    Returns (tag, payload_bytes).
    Raises `ErrValueOutOfRange` if abs(v) >= 2^63.

    [traces-to: TPRD-§4.3.1-getDataTypeINT64]
    """
    if v > _MAX_INT64 or v < _MIN_INT64:
        raise ErrValueOutOfRange()
    av = -v - 1 if v < 0 else v  # absolute index for negative values (two's-complement-friendly)
    if av < _BOUND_INT8:
        return DataType.INT8, _PACK_I8_LE(v)
    if av < _BOUND_INT16:
        return DataType.INT16, _PACK_I16_LE(v)
    if av < _BOUND_INT24:
        # INT24: 3 bytes signed LE; sign-extend on read.
        # Pack as int32 LE, drop the high byte.
        return DataType.INT24, _PACK_I32_LE(v)[:3]
    if av < _BOUND_INT32:
        return DataType.INT32, _PACK_I32_LE(v)
    if av < _BOUND_INT40:
        return DataType.INT40, _PACK_I64_LE(v)[:5]
    if av < _BOUND_INT48:
        return DataType.INT48, _PACK_I64_LE(v)[:6]
    if av < _BOUND_INT56:
        return DataType.INT56, _PACK_I64_LE(v)[:7]
    if av < _BOUND_INT64:
        return DataType.INT64, _PACK_I64_LE(v)
    raise ErrValueOutOfRange()


def _encode_value(v: Any) -> tuple[int, bytes]:
    """Encode a single value to (tag, payload).

    Supported Python types -> tags:
        bool                 -> BOOLEAN     (note: must check BEFORE int — bool ISA int)
        int                  -> INT8..INT64
        float                -> FLOAT64
        str                  -> STRING
        bytes / bytearray    -> BYTE_ARRAY
        datetime             -> DATETIME
        timedelta            -> DATETIME_DURATION
        list                 -> ARRAY (recursive)
        dict                 -> MAP (recursive, str keys only)
        None                 -> INVALID (nil)

    [traces-to: TPRD-§4.3.1-DataType-Tags]
    """
    if v is None:
        return DataType.INVALID, b""
    if isinstance(v, bool):
        # MUST come before int — bool ISA int in Python.
        return DataType.BOOLEAN, b"\x01" if v else b"\x00"
    if isinstance(v, int):
        return _encode_int_value(v)
    if isinstance(v, float):
        return DataType.FLOAT64, _PACK_F64_LE(v)
    if isinstance(v, str):
        b = v.encode("utf-8")
        if len(b) > _MAX_UINT32:
            raise ErrDataTooLarge()
        return DataType.STRING, _PACK_U32_LE(len(b)) + b
    if isinstance(v, (bytes, bytearray)):
        b = bytes(v)
        if len(b) > _MAX_UINT32:
            raise ErrDataTooLarge()
        return DataType.BYTE_ARRAY, _PACK_U32_LE(len(b)) + b
    if isinstance(v, datetime):
        # Render RFC3339-ish; Python's microsecond precision only.
        s = _format_rfc3339(v)
        b = s.encode("utf-8")
        if len(b) > _MAX_UINT32:
            raise ErrDataTooLarge()
        return DataType.DATETIME, _PACK_U32_LE(len(b)) + b
    if isinstance(v, timedelta):
        # Nanoseconds as int64 LE. Python's timedelta is microsecond-precision
        # so the low 3 decimal digits will always be zero (TPRD §4.3.4 quirk 4).
        ns = (
            v.days * 86_400_000_000_000
            + v.seconds * 1_000_000_000
            + v.microseconds * 1_000
        )
        if ns > _MAX_INT64 or ns < _MIN_INT64:
            raise ErrValueOutOfRange()
        return DataType.DATETIME_DURATION, _PACK_I64_LE(ns)
    if isinstance(v, list):
        return DataType.ARRAY, _encode_array_inner(v)
    if isinstance(v, dict):
        return DataType.MAP, _encode_map_inner(v)
    raise ErrUnsupportedDataType()


def _encode_array_inner(arr: list[Any]) -> bytes:
    """Encode an array's body (no header byte): uint16 count + tag + elements.

    Inner-array length cap is uint16 (65535) per TPRD §4.3.4 quirk 1.
    """
    if len(arr) > _MAX_UINT16:
        raise ErrDataTooLarge()
    parts: list[bytes] = [_PACK_U16_LE(len(arr)), bytes([DataType.ARRAY])]
    for elem in arr:
        tag, payload = _encode_value(elem)
        parts.append(bytes([tag]))
        parts.append(payload)
    return b"".join(parts)


def _encode_map_inner(d: dict[str, Any]) -> bytes:
    """Encode a map's body (no header byte): uint16 count + tag + pairs."""
    if len(d) > _MAX_UINT16:
        raise ErrDataTooLarge()
    parts: list[bytes] = [_PACK_U16_LE(len(d)), bytes([DataType.MAP])]
    for k, v in d.items():
        if not isinstance(k, str):
            raise ErrUnsupportedDataType()
        kb = k.encode("utf-8")
        if len(kb) > _MAX_UINT16:
            raise ErrDataTooLarge()
        parts.append(_PACK_U16_LE(len(kb)))
        parts.append(kb)
        tag, payload = _encode_value(v)
        parts.append(bytes([tag]))
        parts.append(payload)
    return b"".join(parts)


def pack_map_custom(d: dict[str, Any]) -> bytes:
    """Pack a dict as CUSTOM-binary (header byte 0x00 + body).

    Worked examples (TPRD §4.3.1):
        pack_map_custom({})         -> b"\\x00\\x00\\x00\\x0f"  (4 bytes)
        pack_map_custom({"k":"v"})  ->
            b"\\x00\\x01\\x00\\x0f\\x01\\x00k\\x0c\\x01\\x00\\x00\\x00v" (13 bytes)

    [traces-to: TPRD-§4.3.1-pack-map]
    [constraint: wire-exact bench/N/A]
    [constraint: p50 <= 30us | bench/bench_codec_pack_map_custom_10field]
    """
    return b"\x00" + _encode_map_inner(d)


def pack_array_custom(arr: list[Any]) -> bytes:
    """Pack a list as CUSTOM-binary (header byte 0x00 + body).

    Top-level length cap is uint16 (65535) per TPRD §4.3.4 quirk 1.

    [traces-to: TPRD-§4.3.1-pack-array]
    [constraint: wire-exact bench/N/A]
    """
    return b"\x00" + _encode_array_inner(arr)


# ============================================================================
# unpack helpers
# ============================================================================


def _decode_int(buf: bytes, pos: int, width: int) -> tuple[int, int]:
    """Decode a signed LE int of `width` bytes starting at `pos`.

    For 1/2/4/8-byte widths uses prebuilt struct.unpack. For 3/5/6/7-byte
    widths uses int.from_bytes with sign-extend.
    """
    if width == 1:
        return _UNPACK_I8_LE(buf, pos)[0], pos + 1
    if width == 2:
        return _UNPACK_I16_LE(buf, pos)[0], pos + 2
    if width == 4:
        return _UNPACK_I32_LE(buf, pos)[0], pos + 4
    if width == 8:
        return _UNPACK_I64_LE(buf, pos)[0], pos + 8
    # 3, 5, 6, 7 — int.from_bytes is sign-aware for signed=True.
    chunk = buf[pos : pos + width]
    if len(chunk) != width:
        raise IndexError("short read")
    return int.from_bytes(chunk, byteorder="little", signed=True), pos + width


def _decode_value(buf: bytes, pos: int, tag: int) -> tuple[Any, int]:
    """Decode a single tagged value at `pos`. Returns (value, new_pos).

    On any structural failure raises one of (IndexError, struct.error,
    UnicodeDecodeError, ValueError). The facade catches them all and
    re-raises as ErrUnpackFailed.
    """
    if tag == DataType.INVALID:
        return None, pos
    if tag == DataType.BOOLEAN:
        b = buf[pos]
        return (b != 0), pos + 1
    if tag == DataType.INT8:
        return _decode_int(buf, pos, 1)
    if tag == DataType.INT16:
        return _decode_int(buf, pos, 2)
    if tag == DataType.INT24:
        return _decode_int(buf, pos, 3)
    if tag == DataType.INT32:
        return _decode_int(buf, pos, 4)
    if tag == DataType.INT40:
        return _decode_int(buf, pos, 5)
    if tag == DataType.INT48:
        return _decode_int(buf, pos, 6)
    if tag == DataType.INT56:
        return _decode_int(buf, pos, 7)
    if tag == DataType.INT64:
        return _decode_int(buf, pos, 8)
    if tag == DataType.FLOAT32:
        return _UNPACK_F32_LE(buf, pos)[0], pos + 4
    if tag == DataType.FLOAT64:
        return _UNPACK_F64_LE(buf, pos)[0], pos + 8
    if tag == DataType.STRING:
        n = _UNPACK_U32_LE(buf, pos)[0]
        pos += 4
        s = buf[pos : pos + n].decode("utf-8")
        if len(s.encode("utf-8")) != n:
            # underlying short slice silently truncates; need explicit check
            # via len() of decoded bytes against declared length.
            raise IndexError("short string read")
        return s, pos + n
    if tag == DataType.ARRAY:
        return _decode_array_inner(buf, pos)
    if tag == DataType.BYTE_ARRAY:
        n = _UNPACK_U32_LE(buf, pos)[0]
        pos += 4
        chunk = bytes(buf[pos : pos + n])
        if len(chunk) != n:
            raise IndexError("short bytes read")
        return chunk, pos + n
    if tag == DataType.MAP:
        return _decode_map_inner(buf, pos)
    if tag == DataType.DATETIME:
        n = _UNPACK_U32_LE(buf, pos)[0]
        pos += 4
        s = buf[pos : pos + n].decode("utf-8")
        if len(s.encode("utf-8")) != n:
            raise IndexError("short datetime read")
        return _parse_rfc3339(s), pos + n
    if tag == DataType.DATETIME_DURATION:
        ns = _UNPACK_I64_LE(buf, pos)[0]
        pos += 8
        # Python timedelta is microsecond-precision: rounds nanos to micros.
        return timedelta(microseconds=ns / 1000), pos
    # Unknown tag — bubble up via ErrUnpackFailed at facade.
    raise ValueError(f"unknown tag 0x{tag:02x}")


def _decode_array_inner(buf: bytes, pos: int) -> tuple[list[Any], int]:
    count = _UNPACK_U16_LE(buf, pos)[0]
    pos += 2
    if buf[pos] != DataType.ARRAY:
        raise ValueError("array tag mismatch")
    pos += 1
    out: list[Any] = []
    for _ in range(count):
        tag = buf[pos]
        pos += 1
        v, pos = _decode_value(buf, pos, tag)
        out.append(v)
    return out, pos


def _decode_map_inner(buf: bytes, pos: int) -> tuple[dict[str, Any], int]:
    count = _UNPACK_U16_LE(buf, pos)[0]
    pos += 2
    if buf[pos] != DataType.MAP:
        raise ValueError("map tag mismatch")
    pos += 1
    out: dict[str, Any] = {}
    for _ in range(count):
        klen = _UNPACK_U16_LE(buf, pos)[0]
        pos += 2
        key = buf[pos : pos + klen].decode("utf-8")
        if len(key.encode("utf-8")) != klen:
            raise IndexError("short key read")
        pos += klen
        tag = buf[pos]
        pos += 1
        v, pos = _decode_value(buf, pos, tag)
        out[key] = v
    return out, pos


def unpack_map_custom(payload: bytes) -> dict[str, Any]:
    """Decode CUSTOM-binary payload (post-header-byte) to dict.

    Caller has already stripped the 0x00 header byte. Wraps all structural
    failures in ErrUnpackFailed at the facade boundary (algorithms.md §A1.3).
    """
    out, _ = _decode_map_inner(payload, 0)
    return out


def unpack_array_custom(payload: bytes) -> list[Any]:
    """Decode CUSTOM-binary payload (post-header-byte) to list."""
    out, _ = _decode_array_inner(payload, 0)
    return out


# ----- datetime helpers (kept internal — datetime semantics are TPRD §4.3.4 quirk 4) -----


def _format_rfc3339(dt: datetime) -> str:
    """Format a datetime in RFC3339-ish form (microsecond resolution).

    Output shape: `2024-01-02T15:04:05.123456Z` (UTC, trailing `Z`) or
    `2024-01-02T15:04:05.123456+05:30` (explicit offset).
    """
    if dt.tzinfo is None:
        # Treat naive as UTC for cross-language sanity.
        dt = dt.replace(tzinfo=UTC)
    s = dt.strftime("%Y-%m-%dT%H:%M:%S.%f")
    off = dt.utcoffset()
    if off is None or off == timedelta(0):
        return s + "Z"
    total = int(off.total_seconds())
    sign = "+" if total >= 0 else "-"
    total = abs(total)
    return f"{s}{sign}{total // 3600:02d}:{(total % 3600) // 60:02d}"


def _parse_rfc3339(s: str) -> datetime:
    """Parse the format produced by `_format_rfc3339`.

    Accepts trailing `Z` (-> UTC) or `±HH:MM` offset.
    """
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        return datetime.fromisoformat(s)
    except ValueError:
        # Last-ditch: no fractional seconds.
        return datetime.strptime(s, "%Y-%m-%dT%H:%M:%S%z")


__all__ = [
    "_encode_value",
    "pack_array_custom",
    "pack_map_custom",
    "unpack_array_custom",
    "unpack_map_custom",
]
