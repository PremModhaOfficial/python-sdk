"""Re-export of private regex validators (CONV-5 fix, D3 iter 3).

This module is the single import target for the 7 events-domain
``__post_init__`` validators (StreamConfig, ConsumerConfig,
TenantConsumerConfig, RequesterConfig, KeyValueConfig, ObjectStoreConfig,
ObjectMeta) AND for ``stores._tenant.TenantKVStore`` /
``stores._tenant.TenantObjectStore`` (TPRD §15.32).

Centralizing the import here means the underlying regex bodies live in
``_const.py`` and consumers never repeat the pattern strings — the
"single source of truth" property CONV-5 was opened to enforce.

The regex names retain their leading underscore: they are PRIVATE to the
``motadata_py_sdk`` codebase. Caller code outside the SDK MUST NOT
import these directly.

[traces-to: TPRD-§15.32]
"""

from __future__ import annotations

from motadata_py_sdk.events.utils._const import (
    _BUCKET_NAME_REGEX,
    _CONSUMER_NAME_REGEX,
    _MAX_DESCRIPTION_LEN,
    _OBJECT_NAME_REGEX,
    _STREAM_NAME_REGEX,
    _SUBJECT_REGEX,
    _TENANT_ID_REGEX,
    MaxTenantIDLength,
)

__all__ = [
    "_BUCKET_NAME_REGEX",
    "_CONSUMER_NAME_REGEX",
    "_MAX_DESCRIPTION_LEN",
    "_OBJECT_NAME_REGEX",
    "_STREAM_NAME_REGEX",
    "_SUBJECT_REGEX",
    "_TENANT_ID_REGEX",
    "MaxTenantIDLength",
]
