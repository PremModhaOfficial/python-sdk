"""MsgPack codec — pack with default options + DoS-safe unpack wrapper.

`msgpack_unpack_safe` is the SINGLE chokepoint through which every msgpack
decode in this package flows. Calling `msgpack.unpackb(...)` directly anywhere
inside `motadata_py_sdk.codec` is BANNED and grep-gated by
`sdk-security-devil` (algorithms.md §A16).

Cap rationale (TPRD §SEC-2 / algorithms.md §A16):
    Without per-container caps, an attacker-controlled msgpack frame
    declaring a 4-GiB string in its length prefix triggers a 4-GiB
    pre-allocation in libmsgpack BEFORE the buffer-length-mismatch check
    fires. On a typical 16-GiB pod this is an OOM kill.

Cap-violation behavior (SEC-7 finding, H5-rev-3 D3 iter 2):
    msgpack-python raises plain `ValueError` (NOT `UnpackException`) when a
    length field exceeds a cap. The codec facade catches `ValueError` in its
    except clause (algorithms.md §A1.3) and re-raises as `ErrUnpackFailed`.

[traces-to: TPRD-§4.3.2-MsgPack]
[traces-to: TPRD-§4.3.2-msgpack-DoS-safety]
"""
from __future__ import annotations

from typing import Any, Final

import msgpack

# ----- DoS-safety caps (mirror Go's NATS server-side max_msg_size) -----

DEFAULT_MAX_MSG_BYTES: Final[int] = 4 * 1024 * 1024  # 4 MiB; matches NATS default
DEFAULT_MAX_ARRAY_LEN: Final[int] = 64 * 1024
DEFAULT_MAX_MAP_LEN: Final[int] = 64 * 1024
DEFAULT_MAX_STR_LEN: Final[int] = 256 * 1024
DEFAULT_MAX_BIN_LEN: Final[int] = DEFAULT_MAX_MSG_BYTES


def msgpack_pack(obj: Any) -> bytes:
    """Pack a Python object as msgpack with cross-language-compatible defaults.

    Defaults (mirror Go vmihailenco/msgpack v5 default behavior per TPRD §4.3.2):
        use_bin_type = True   - bytes round-trip via msgpack `bin` family
        datetime = True       - datetime via msgpack timestamp ext type -1

    Note: msgpack library is C-implemented; per-call dispatch overhead is the
    primary cost (oracle reference is ~6us p50 for a 10-field map per
    perf-budget.md Section A row 2).

    [traces-to: TPRD-§4.3.2-MsgPack]
    """
    return bytes(msgpack.packb(obj, use_bin_type=True, datetime=True))


def msgpack_unpack_safe(data: bytes) -> Any:
    """DoS-safe wrapper around `msgpack.unpackb`.

    Use this everywhere msgpack bytes are decoded; calling `msgpack.unpackb`
    directly inside `motadata_py_sdk.codec` is BANNED at impl-review time
    (`sdk-security-devil` grep gate).

    Args:
        data: raw msgpack-encoded bytes (no codec header byte).

    Returns:
        The decoded Python value (dict / list / scalar / datetime).

    Raises:
        ValueError: a length field exceeds one of the DEFAULT_MAX_* caps
            (msgpack-python raises ValueError for cap violations, NOT
            UnpackException — verified empirically at H5-rev-3 D3 iter 2
            SEC-7 with crafted array32 declaring 1M entries).
        msgpack.exceptions.UnpackException: other malformed payloads
            (truncated buffer, unknown ext type, etc.).

    Both are caught at the codec facade (`unpack_map`/`unpack_array`) and
    re-raised as `ErrUnpackFailed`.

    [traces-to: TPRD-§4.3.2-msgpack-DoS-safety §SEC-7]
    """
    return msgpack.unpackb(
        data,
        max_str_len=DEFAULT_MAX_STR_LEN,
        max_bin_len=DEFAULT_MAX_BIN_LEN,
        max_array_len=DEFAULT_MAX_ARRAY_LEN,
        max_map_len=DEFAULT_MAX_MAP_LEN,
        raw=False,
        timestamp=3,
        strict_map_key=False,
    )


__all__ = [
    "DEFAULT_MAX_ARRAY_LEN",
    "DEFAULT_MAX_BIN_LEN",
    "DEFAULT_MAX_MAP_LEN",
    "DEFAULT_MAX_MSG_BYTES",
    "DEFAULT_MAX_STR_LEN",
    "msgpack_pack",
    "msgpack_unpack_safe",
]
