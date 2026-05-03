"""Encoder + DataType enums for the custom binary codec wire format.

The header byte selects encoder; the per-value tag selects type. Both are
single bytes on the wire. Spelling and integer values are byte-exact with
the Go SDK constants in `motadatagosdk/core/codec/`.

[traces-to: TPRD-§4.3-Header-Byte]
[traces-to: TPRD-§4.3.1-DataType-Tags]
"""
from __future__ import annotations

from enum import IntEnum
from typing import Final


class Encoder(IntEnum):
    """Codec header byte.

    CUSTOM  = 0x00 - custom binary, see TPRD §4.3.1
    MSGPACK = 0x01 - msgpack-default-options, see TPRD §4.3.2

    Other byte values raise `ErrUnsupportedCodec` on unpack.

    [traces-to: TPRD-§4.3-Header-Byte]
    """

    CUSTOM = 0x00
    MSGPACK = 0x01


class DataType(IntEnum):
    """Custom-binary type tags (1 byte each).

    Width and encoding per TPRD §4.3.1:
        BOOLEAN  -> 1 byte (0x00 / 0x01)
        INT8..64 -> signed LE, smallest fitting width
        FLOAT32  -> reserved; only emitted on Go-side round-trip
        FLOAT64  -> 8 bytes IEEE-754 LE
        STRING   -> uint32 LE length + UTF-8 bytes
        ARRAY    -> uint16 LE count + tag(13) + elements
        BYTE_ARRAY -> uint32 LE length + raw bytes
        MAP      -> uint16 LE count + tag(15) + pairs
        DATETIME -> uint32 LE length + RFC3339Nano UTF-8
        DATETIME_DURATION -> int64 LE nanoseconds

    [traces-to: TPRD-§4.3.1-DataType-Tags]
    """

    INVALID = 0
    BOOLEAN = 1
    INT8 = 2
    INT16 = 3
    INT24 = 4
    INT32 = 5
    INT40 = 6
    INT48 = 7
    INT56 = 8
    INT64 = 9
    FLOAT32 = 10
    FLOAT64 = 11
    STRING = 12
    ARRAY = 13
    BYTE_ARRAY = 14
    MAP = 15
    DATETIME = 16
    DATETIME_DURATION = 17


# Wire-format width caps. Each cap is documented in TPRD §4.3.1 / §4.3.4.

_MAX_UINT16: Final[int] = 0xFFFF      # array / map count + key length
_MAX_UINT32: Final[int] = 0xFFFFFFFF  # string / byte_array length
_MAX_INT64: Final[int] = (1 << 63) - 1
_MIN_INT64: Final[int] = -(1 << 63)


__all__ = [
    "_MAX_INT64",
    "_MAX_UINT16",
    "_MAX_UINT32",
    "_MIN_INT64",
    "DataType",
    "Encoder",
]
