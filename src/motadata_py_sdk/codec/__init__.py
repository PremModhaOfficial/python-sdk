"""motadata_py_sdk.codec — wire-format codec for events.

Public API (single source of truth; re-exported from underscore-prefixed
private modules per design/package-layout.md):

    Enums:
        Encoder        - header byte selector (CUSTOM=0x00, MSGPACK=0x01)
        DataType       - per-value type tags for custom binary

    Pack / unpack facade (header-byte dispatch):
        pack_map(data, encoder) -> bytes
        pack_array(data, encoder) -> bytes
        unpack_map(buf) -> dict
        unpack_array(buf) -> list

    DoS-safe msgpack chokepoint + caps:
        msgpack_unpack_safe(data) -> Any
        DEFAULT_MAX_MSG_BYTES, DEFAULT_MAX_ARRAY_LEN, DEFAULT_MAX_MAP_LEN,
        DEFAULT_MAX_STR_LEN, DEFAULT_MAX_BIN_LEN

    Sentinels:
        CodecError (base) + ErrUnpackFailed, ErrUnsupportedCodec,
        ErrUnsupportedDataType, ErrValueOutOfRange, ErrDataTooLarge

[traces-to: TPRD-§4.3]
"""
from __future__ import annotations

from ._encoder import DataType, Encoder
from ._errors import (
    CodecError,
    ErrDataTooLarge,
    ErrUnpackFailed,
    ErrUnsupportedCodec,
    ErrUnsupportedDataType,
    ErrValueOutOfRange,
)
from ._facade import pack_array, pack_map, unpack_array, unpack_map
from ._msgpack import (
    DEFAULT_MAX_ARRAY_LEN,
    DEFAULT_MAX_BIN_LEN,
    DEFAULT_MAX_MAP_LEN,
    DEFAULT_MAX_MSG_BYTES,
    DEFAULT_MAX_STR_LEN,
    msgpack_unpack_safe,
)

__all__ = [
    "DEFAULT_MAX_ARRAY_LEN",
    "DEFAULT_MAX_BIN_LEN",
    "DEFAULT_MAX_MAP_LEN",
    "DEFAULT_MAX_MSG_BYTES",
    "DEFAULT_MAX_STR_LEN",
    "CodecError",
    "DataType",
    "Encoder",
    "ErrDataTooLarge",
    "ErrUnpackFailed",
    "ErrUnsupportedCodec",
    "ErrUnsupportedDataType",
    "ErrValueOutOfRange",
    "msgpack_unpack_safe",
    "pack_array",
    "pack_map",
    "unpack_array",
    "unpack_map",
]
