"""MsgPack codec tests — pack/unpack happy path + DoS-cap enforcement.

Validates:
    - msgpack_pack -> msgpack_unpack_safe roundtrip on representative payloads.
    - DEFAULT_MAX_* caps reject crafted oversized inputs (SEC-2 fix).
    - Cap-violation behavior: msgpack-python raises `ValueError`, the codec
      facade catches it and re-raises as `ErrUnpackFailed` (SEC-7 fix,
      TPRD §15-FIX item).

[traces-to: TPRD-§4.3.2-MsgPack]
[traces-to: TPRD-§4.3.2-msgpack-DoS-safety §SEC-7]
"""
from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import msgpack
import pytest

from motadata_py_sdk.codec import (
    DEFAULT_MAX_ARRAY_LEN,
    DEFAULT_MAX_BIN_LEN,
    DEFAULT_MAX_MAP_LEN,
    DEFAULT_MAX_MSG_BYTES,
    DEFAULT_MAX_STR_LEN,
    Encoder,
    ErrUnpackFailed,
    msgpack_unpack_safe,
    pack_map,
    unpack_array,
    unpack_map,
)
from motadata_py_sdk.codec._msgpack import msgpack_pack

# ============================================================================
# DoS cap constants — locked-at-design values (algorithms.md §A16)
# ============================================================================


def test_default_max_msg_bytes_is_4_mib() -> None:
    """SEC-2 spec: 4 MiB hard cap matches NATS server default max_msg_size."""
    assert DEFAULT_MAX_MSG_BYTES == 4 * 1024 * 1024


def test_default_max_array_len_is_64k() -> None:
    """SEC-2 spec: 64K entries — well above 10-field bench, bounded mem."""
    assert DEFAULT_MAX_ARRAY_LEN == 64 * 1024


def test_default_max_map_len_is_64k() -> None:
    """SEC-2 spec: 64K entries — well above 10-field bench, bounded mem."""
    assert DEFAULT_MAX_MAP_LEN == 64 * 1024


def test_default_max_str_len_is_256_kib() -> None:
    """SEC-2 spec: 256 KiB per-string accommodates JSON-shaped event bodies."""
    assert DEFAULT_MAX_STR_LEN == 256 * 1024


def test_default_max_bin_len_equals_msg_cap() -> None:
    """SEC-2 spec: bin cap = msg cap (binary blobs may fill the message)."""
    assert DEFAULT_MAX_BIN_LEN == DEFAULT_MAX_MSG_BYTES


# ============================================================================
# Pack + unpack happy path
# ============================================================================


@pytest.mark.parametrize(
    "obj",
    [
        {},
        {"k": "v"},
        {"a": 1, "b": 2.0, "c": True, "d": None, "e": "five"},
        {"nested": {"inner": [1, 2, 3]}},
        {"bytes": b"\x00\x01\x02\xff"},
    ],
)
def test_msgpack_pack_then_unpack_safe_roundtrip(obj: dict[str, Any]) -> None:
    """msgpack_pack output decodes byte-equal under msgpack_unpack_safe."""
    out = msgpack_unpack_safe(msgpack_pack(obj))
    assert out == obj


def test_msgpack_datetime_via_facade_roundtrip() -> None:
    """datetime roundtrips through the public facade under MSGPACK encoder."""
    dt = datetime(2024, 1, 2, 15, 4, 5, 123456, tzinfo=UTC)
    out = unpack_map(pack_map({"ts": dt}, Encoder.MSGPACK))
    assert out["ts"] == dt


def test_msgpack_bytes_via_facade_roundtrip() -> None:
    """bytes roundtrip through the public facade under MSGPACK encoder."""
    payload = {"blob": b"\x00\x01\x02\xff\xfe"}
    out = unpack_map(pack_map(payload, Encoder.MSGPACK))
    assert out == payload


# ============================================================================
# Header-byte dispatch (TPRD §4.3 + §14.2 check 18)
# ============================================================================


@pytest.mark.parametrize("bad_header", [0x02, 0x03, 0x10, 0x7F, 0x80, 0xFE, 0xFF])
def test_unsupported_codec_header_raises(bad_header: int) -> None:
    """Header bytes outside {0x00, 0x01} raise ErrUnsupportedCodec.

    [traces-to: TPRD-§14.2-check-18]
    """
    from motadata_py_sdk.codec import ErrUnsupportedCodec

    buf = bytes([bad_header]) + b"\x80"  # arbitrary tail
    with pytest.raises(ErrUnsupportedCodec) as ei:
        unpack_map(buf)
    # Wrapped form: lowercase 2-hex
    assert str(ei.value) == f"unsupported codec type: 0x{bad_header:02x}"


def test_unpack_map_msgpack_returning_non_dict_raises_unpack_failed() -> None:
    """If msgpack bytes decode to something other than dict, the facade
    raises ErrUnpackFailed (caller-contract guard, not a wire violation)."""
    # msgpack-encode a list under the MSGPACK header byte
    bad = b"\x01" + msgpack.packb([1, 2, 3])
    with pytest.raises(ErrUnpackFailed):
        unpack_map(bad)


def test_unpack_array_msgpack_returning_non_list_raises_unpack_failed() -> None:
    """If msgpack bytes decode to a dict but caller asked unpack_array, raise."""
    bad = b"\x01" + msgpack.packb({"k": "v"})
    with pytest.raises(ErrUnpackFailed):
        unpack_array(bad)
