"""Codec sentinel exceptions with byte-exact `.args[0]` strings.

Every sentinel's `str()` representation MUST match TPRD §4.3.3 byte-for-byte.
These strings cross language boundaries (cross-checked against Go SDK error
strings in `motadatagosdk/utils/errors.go`).

The `Err<Name>` naming (rather than ruff-N818's preferred `<Name>Error`)
mirrors the Go SDK sentinel naming exactly — the wire-contract requires the
Python error class name be discoverable from the Go-side string and vice
versa. Ruff's N818 is suppressed for this module.

[traces-to: TPRD-§4.3.3]
"""
# ruff: noqa: N818
from __future__ import annotations


class CodecError(Exception):
    """Base class for all codec error sentinels.

    [traces-to: TPRD-§4.3.3]
    """


class ErrUnpackFailed(CodecError):
    """Decode failure umbrella.

    All exceptions raised internally during `unpack_map` / `unpack_array`
    (truncation, malformed UTF-8, struct underflow, msgpack cap violations)
    are caught and re-raised as `ErrUnpackFailed`. This mirrors the Go SDK's
    `defer recover()` convention in `unpacker.go`.

    str() == "unpack failed: invalid or corrupted data"

    [traces-to: TPRD-§4.3.3-ErrUnpackFailed]
    """

    _MESSAGE = "unpack failed: invalid or corrupted data"

    def __init__(self) -> None:
        super().__init__(self._MESSAGE)


class ErrUnsupportedCodec(CodecError):
    """Header byte is neither 0x00 (CUSTOM) nor 0x01 (MSGPACK).

    The plain form is `"unsupported codec type"`; the wrapped form is
    `"unsupported codec type: 0x<NN>"` (lowercase 2-hex). Both forms cross
    the wire and are matched in cross-language tests.

    [traces-to: TPRD-§4.3.3-ErrUnsupportedCodec]
    """

    _BARE_MESSAGE = "unsupported codec type"

    def __init__(self, byte_value: int | None = None) -> None:
        if byte_value is None:
            super().__init__(self._BARE_MESSAGE)
        else:
            super().__init__(f"{self._BARE_MESSAGE}: 0x{byte_value:02x}")


class ErrUnsupportedDataType(CodecError):
    """A value's Python type does not map to any DataType tag.

    str() == "unsupported data type"

    [traces-to: TPRD-§4.3.3-ErrUnsupportedDataType]
    """

    _MESSAGE = "unsupported data type"

    def __init__(self) -> None:
        super().__init__(self._MESSAGE)


class ErrValueOutOfRange(CodecError):
    """An int value is outside [-2^63, 2^63 - 1].

    str() == "value out of supported range"

    [traces-to: TPRD-§4.3.3-ErrValueOutOfRange]
    """

    _MESSAGE = "value out of supported range"

    def __init__(self) -> None:
        super().__init__(self._MESSAGE)


class ErrDataTooLarge(CodecError):
    """A length field would overflow its on-wire width.

    Triggered by:
        - top-level array with > 65535 elements (uint16 cap, §4.3.4 quirk 1)
        - top-level map with > 65535 entries (same)
        - string/bytes longer than 2^32 - 1 bytes (uint32 cap)
        - utf-8-encoded key longer than 65535 bytes (uint16 cap)

    str() == "data too large for codec length fields"

    [traces-to: TPRD-§4.3.3-ErrDataTooLarge]
    """

    _MESSAGE = "data too large for codec length fields"

    def __init__(self) -> None:
        super().__init__(self._MESSAGE)


__all__ = [
    "CodecError",
    "ErrDataTooLarge",
    "ErrUnpackFailed",
    "ErrUnsupportedCodec",
    "ErrUnsupportedDataType",
    "ErrValueOutOfRange",
]
