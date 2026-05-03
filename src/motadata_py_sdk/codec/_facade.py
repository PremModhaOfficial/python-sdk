"""Header-byte dispatch facade for pack_map / pack_array / unpack_map / unpack_array.

The facade is the only public entry point — it dispatches on the Encoder
selector for pack and on the leading header byte for unpack, and wraps every
unpack call in a try/except that mirrors Go's `defer recover()` convention
(algorithms.md §A1.3).

[traces-to: TPRD-§4.3-Codec-Wire-Format]
[traces-to: TPRD-§4.3.1-pack-map]
[traces-to: TPRD-§4.3.1-pack-array]
[traces-to: TPRD-§4.3.1-unpack-map]
[traces-to: TPRD-§4.3.1-unpack-array]
"""
from __future__ import annotations

import struct
from typing import Any

import msgpack

from ._custom import (
    pack_array_custom,
    pack_map_custom,
    unpack_array_custom,
    unpack_map_custom,
)
from ._encoder import Encoder
from ._errors import (
    ErrUnpackFailed,
    ErrUnsupportedCodec,
)
from ._msgpack import msgpack_pack, msgpack_unpack_safe


def pack_map(data: dict[str, Any], encoder: Encoder) -> bytes:
    """Pack a dict; the result is `header_byte || encoder_payload`.

    Encoder.CUSTOM  -> custom binary per TPRD §4.3.1
    Encoder.MSGPACK -> msgpack with default options per TPRD §4.3.2

    Worked examples (TPRD §4.3.1 / algorithms.md §A1.4):
        pack_map({}, CUSTOM)       -> b"\\x00\\x00\\x00\\x0f"
        pack_map({}, MSGPACK)      -> b"\\x01\\x80"
        pack_map({"k":"v"}, CUSTOM) ->
            b"\\x00\\x01\\x00\\x0f\\x01\\x00k\\x0c\\x01\\x00\\x00\\x00v"

    Raises:
        ErrDataTooLarge: top-level dict has > 65535 entries, or any string
            value > 2^32 bytes, or any utf-8 key > 65535 bytes.
        ErrValueOutOfRange: an int value outside [-2^63, 2^63 - 1].
        ErrUnsupportedDataType: a value's Python type has no DataType tag,
            or a non-str dict key was encountered.
        ErrUnsupportedCodec: encoder is not CUSTOM or MSGPACK.

    [traces-to: TPRD-§4.3.1-pack-map]
    [constraint: wire-exact bench/N/A]
    [constraint: p50 <= 30us | bench/bench_codec_pack_map_custom_10field]
    """
    if encoder == Encoder.CUSTOM:
        return pack_map_custom(data)
    if encoder == Encoder.MSGPACK:
        return b"\x01" + msgpack_pack(data)
    raise ErrUnsupportedCodec(int(encoder))


def pack_array(data: list[Any], encoder: Encoder) -> bytes:
    """Pack a list; result is `header_byte || encoder_payload`.

    Top-level array length cap is uint16 (65535) per TPRD §4.3.4 quirk 1.

    Raises:
        ErrDataTooLarge: top-level list has > 65535 elements (quirk 1).
        ErrUnsupportedCodec: encoder is not CUSTOM or MSGPACK.

    [traces-to: TPRD-§4.3.1-pack-array]
    [constraint: wire-exact bench/N/A]
    """
    if encoder == Encoder.CUSTOM:
        return pack_array_custom(data)
    if encoder == Encoder.MSGPACK:
        return b"\x01" + msgpack_pack(data)
    raise ErrUnsupportedCodec(int(encoder))


def unpack_map(buf: bytes) -> dict[str, Any]:
    """Decode bytes back to dict by inspecting the leading header byte.

    `buf[0]` == 0x00 -> custom binary, see TPRD §4.3.1
    `buf[0]` == 0x01 -> msgpack via msgpack_unpack_safe (DoS caps applied)
    other            -> `ErrUnsupportedCodec("unsupported codec type: 0x<NN>")`

    All structural failures (truncation, malformed UTF-8, struct underflow,
    msgpack cap violations / corrupt payload) are caught and re-raised as
    `ErrUnpackFailed` per algorithms.md §A1.3.

    [traces-to: TPRD-§4.3.1-unpack-map]
    [constraint: wire-exact bench/N/A]
    [constraint: p50 <= 35us | bench/bench_codec_unpack_map_custom_10field]
    """
    if not buf:
        raise ErrUnpackFailed()
    enc = buf[0]
    if enc == Encoder.CUSTOM:
        try:
            return unpack_map_custom(buf[1:])
        except (IndexError, UnicodeDecodeError, struct.error, ValueError) as e:
            # SEC-7 fix: ValueError covers msgpack cap violations even on the
            # custom path (rare, but the unified except keeps the contract
            # trivially provable: one sentinel class for all decode failures).
            raise ErrUnpackFailed() from e
    if enc == Encoder.MSGPACK:
        try:
            result = msgpack_unpack_safe(buf[1:])
        except (
            ValueError,
            msgpack.exceptions.ExtraData,
            msgpack.exceptions.FormatError,
            msgpack.exceptions.StackError,
            msgpack.exceptions.UnpackException,
        ) as e:
            raise ErrUnpackFailed() from e
        if not isinstance(result, dict):
            # Caller asked for unpack_map but bytes decoded to something else.
            raise ErrUnpackFailed()
        return result
    raise ErrUnsupportedCodec(enc)


def unpack_array(buf: bytes) -> list[Any]:
    """Decode bytes back to list. Same recover semantics as unpack_map.

    [traces-to: TPRD-§4.3.1-unpack-array]
    [constraint: wire-exact bench/N/A]
    """
    if not buf:
        raise ErrUnpackFailed()
    enc = buf[0]
    if enc == Encoder.CUSTOM:
        try:
            return unpack_array_custom(buf[1:])
        except (IndexError, UnicodeDecodeError, struct.error, ValueError) as e:
            raise ErrUnpackFailed() from e
    if enc == Encoder.MSGPACK:
        try:
            result = msgpack_unpack_safe(buf[1:])
        except (
            ValueError,
            msgpack.exceptions.ExtraData,
            msgpack.exceptions.FormatError,
            msgpack.exceptions.StackError,
            msgpack.exceptions.UnpackException,
        ) as e:
            raise ErrUnpackFailed() from e
        if not isinstance(result, list):
            raise ErrUnpackFailed()
        return result
    raise ErrUnsupportedCodec(enc)


__all__ = [
    "pack_array",
    "pack_map",
    "unpack_array",
    "unpack_map",
]
