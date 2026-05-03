"""Module-level Final constants for the events.utils package.

Two flavors:

1. Public ``Final[str | int]`` constants exposed via the package
   ``__init__.py`` (wildcards, content types, max-length declarations).
2. Private ``Final[re.Pattern[str]]`` validators consumed at runtime by the
   7 events-domain dataclass ``__post_init__`` validators (CONV-5 fix,
   D3 iter 3) AND by ``stores._tenant.TenantKVStore`` /
   ``stores._tenant.TenantObjectStore`` (TPRD §15.32 — restored at
   H5-rev-3 D3 iter 2).

Centralizing the regex sources here means: one place to read, one place to
audit, one place to rebench against the ReDoS-linearity check
(SEC-13 defense-in-depth).

[traces-to: TPRD-§4.4]
"""

from __future__ import annotations

import re
from typing import Final

# --- 1. Public wildcard / separator constants (TPRD §4.4) ---

WildcardSingle: Final[str] = "*"
"""Single-token wildcard in a NATS subject. [traces-to: TPRD-§4.4]"""

WildcardMulti: Final[str] = ">"
"""Multi-token (trailing) wildcard in a NATS subject. [traces-to: TPRD-§4.4]"""

DefaultSeparator: Final[str] = "."
"""Subject token separator. [traces-to: TPRD-§4.4]"""

# --- 2. Public length caps ---

MaxSubjectLength: Final[int] = 256
"""Declared subject length cap. NOT enforced (mirror Go SDK).

[traces-to: TPRD-§4.4]
"""

MaxTenantIDLength: Final[int] = 128
"""Tenant ID length cap. ENFORCED in ``TenantKVStore`` / ``TenantObjectStore``
constructors per TPRD §15.32 (restored H5-rev-3 D3 iter 2).

[traces-to: TPRD-§4.4]
"""

# --- 3. Public content-type constants (TPRD §4.1) ---

CONTENT_TYPE_JSON: Final[str] = "application/json"
"""JSON content-type label. [traces-to: TPRD-§4.1]"""

CONTENT_TYPE_MSGPACK: Final[str] = "application/msgpack"
"""MsgPack content-type label. [traces-to: TPRD-§4.1]"""

CONTENT_TYPE_OCTET_STREAM: Final[str] = "application/octet-stream"
"""Opaque-bytes content-type label. [traces-to: TPRD-§4.1]"""

CONTENT_TYPE_PROTOBUF: Final[str] = "application/protobuf"
"""Protobuf content-type label. [traces-to: TPRD-§4.1]"""

CONTENT_TYPE_TEXT_PLAIN: Final[str] = "text/plain"
"""Plain-text content-type label. [traces-to: TPRD-§4.1]"""

# --- 4. Private regex validators (CONV-5 fix, D3 iter 3 + TPRD §15.32) ---
#
# All patterns are LINEAR (no nested quantifiers, no alternation that could
# back-track exponentially) — verified by the SEC-13 ReDoS-linearity test
# in ``tests/unit/events/utils/test_validators.py``.

_TENANT_ID_REGEX: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]*$")
"""Tenant ID validator. Starts alphanumeric; body alphanumeric + ``_`` + ``-``.

Used by ``TenantKVStore.__init__`` and ``TenantObjectStore.__init__`` per
TPRD §15.32. Go SDK has NO equivalent enforcement; Python tightens.

[traces-to: TPRD-§15.32]
"""

_STREAM_NAME_REGEX: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z0-9_-]+$")
"""NATS stream name validator. No separators / wildcards permitted.

[traces-to: TPRD-§7.1-StreamConfig-validation]
"""

_CONSUMER_NAME_REGEX: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z0-9_-]+$")
"""NATS consumer durable-name validator. Same charset as stream name.

[traces-to: TPRD-§7.3-ConsumerConfig-validation]
"""

_SUBJECT_REGEX: Final[re.Pattern[str]] = re.compile(
    r"^([A-Za-z0-9_-]+|\*)(\.([A-Za-z0-9_-]+|\*))*(\.>)?$"
)
"""JetStream subject pattern validator. Dot-separated alphanumeric tokens
with optional ``*`` wildcards and optional trailing ``.>``.

[traces-to: TPRD-§4.4]
"""

_BUCKET_NAME_REGEX: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z0-9_-]+$")
"""KV / Object Store bucket-name validator. Same charset as stream name.

[traces-to: TPRD-§8-bucket-validation]
"""

_OBJECT_NAME_REGEX: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z0-9._/-]+$")
"""Object name validator. Bucket charset PLUS ``.`` and ``/`` (path-like).

[traces-to: TPRD-§8.2-ObjectMeta-validation]
"""

_MAX_DESCRIPTION_LEN: Final[int] = 1024
"""Description / metadata free-text cap. Bounded so misuse cannot push
1 MB descriptions through the wire.

[traces-to: TPRD-§7.1-StreamConfig-validation]
"""

__all__ = [
    "CONTENT_TYPE_JSON",
    "CONTENT_TYPE_MSGPACK",
    "CONTENT_TYPE_OCTET_STREAM",
    "CONTENT_TYPE_PROTOBUF",
    "CONTENT_TYPE_TEXT_PLAIN",
    "DefaultSeparator",
    "MaxSubjectLength",
    "MaxTenantIDLength",
    "WildcardMulti",
    "WildcardSingle",
]
