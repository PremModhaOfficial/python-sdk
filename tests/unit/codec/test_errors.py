"""Codec sentinel byte-exact string tests (TPRD §4.3.3 / §14.3 check 27 analog).

Every codec sentinel's `str()` MUST match TPRD §4.3.3 byte-for-byte. These
strings cross language boundaries.

[traces-to: TPRD-§4.3.3]
"""
from __future__ import annotations

import pytest

from motadata_py_sdk.codec import (
    CodecError,
    ErrDataTooLarge,
    ErrUnpackFailed,
    ErrUnsupportedCodec,
    ErrUnsupportedDataType,
    ErrValueOutOfRange,
)


@pytest.mark.parametrize(
    ("exc_cls", "expected"),
    [
        (ErrUnpackFailed, "unpack failed: invalid or corrupted data"),
        (ErrUnsupportedDataType, "unsupported data type"),
        (ErrValueOutOfRange, "value out of supported range"),
        (ErrDataTooLarge, "data too large for codec length fields"),
    ],
)
def test_zero_arg_sentinel_str_byte_exact(exc_cls: type[Exception], expected: str) -> None:
    """Each zero-arg sentinel renders to its TPRD §4.3.3 byte-exact string."""
    assert str(exc_cls()) == expected


def test_unsupported_codec_bare_form() -> None:
    """`ErrUnsupportedCodec()` renders to the bare TPRD §4.3.3 form."""
    assert str(ErrUnsupportedCodec()) == "unsupported codec type"


@pytest.mark.parametrize(
    ("byte_value", "expected"),
    [
        (0x02, "unsupported codec type: 0x02"),
        (0xFF, "unsupported codec type: 0xff"),
        (0x10, "unsupported codec type: 0x10"),
        (0x00, "unsupported codec type: 0x00"),  # not a real failure path; just format
    ],
)
def test_unsupported_codec_wrapped_form_lowercase_hex(byte_value: int, expected: str) -> None:
    """Wrapped form uses lowercase 2-hex zero-padded byte (TPRD §4.3.3)."""
    assert str(ErrUnsupportedCodec(byte_value)) == expected


def test_all_sentinels_inherit_codecerror() -> None:
    """Every sentinel ISA CodecError so a single `except CodecError` catches all."""
    for cls in (
        ErrUnpackFailed,
        ErrUnsupportedCodec,
        ErrUnsupportedDataType,
        ErrValueOutOfRange,
        ErrDataTooLarge,
    ):
        assert issubclass(cls, CodecError)
        assert issubclass(cls, Exception)


def test_codecerror_is_a_real_base() -> None:
    """CodecError is a usable except-target on its own."""
    with pytest.raises(CodecError):
        raise ErrUnpackFailed()
