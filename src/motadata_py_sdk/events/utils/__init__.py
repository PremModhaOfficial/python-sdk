"""Public surface of ``motadata_py_sdk.events.utils``.

Re-exports:

  * 36 sentinel exceptions (25 retryable + 9 non-retryable +
    ``ErrCircuitOpen`` + ``ErrRateLimitExceeded`` per CONV-12 fix D3 iter 3).
  * 6 wrapper types (``Error``, ``TenantError``, ``SerializationError``,
    ``ConfigError``, ``ValidationError``, ``MultiError``).
  * 2 classifiers (``is_retryable``, ``is_temporary``).
  * 4 ContextVar slot pairs (8 set_/get_ helpers).
  * 8 module-level ``Final`` constants (wildcards + content types +
    ``MaxTenantIDLength`` + ``MaxSubjectLength``).

Private regex validators (``_TENANT_ID_REGEX``, ``_STREAM_NAME_REGEX``,
``_CONSUMER_NAME_REGEX``, ``_SUBJECT_REGEX``, ``_BUCKET_NAME_REGEX``,
``_OBJECT_NAME_REGEX``, ``_MAX_DESCRIPTION_LEN``) are NOT re-exported —
they live in ``_const.py`` / ``_validators.py`` and are imported inside
the SDK by the 7 dataclass ``__post_init__`` validators.

[traces-to: TPRD-§4.6-Module-events-utils]
"""

from __future__ import annotations

from motadata_py_sdk.events.utils._classifiers import (
    is_retryable,
    is_temporary,
)
from motadata_py_sdk.events.utils._const import (
    CONTENT_TYPE_JSON,
    CONTENT_TYPE_MSGPACK,
    CONTENT_TYPE_OCTET_STREAM,
    CONTENT_TYPE_PROTOBUF,
    CONTENT_TYPE_TEXT_PLAIN,
    DefaultSeparator,
    MaxSubjectLength,
    MaxTenantIDLength,
    WildcardMulti,
    WildcardSingle,
)
from motadata_py_sdk.events.utils._context import (
    get_correlation_id,
    get_message_id,
    get_reply_to,
    get_tenant_id,
    set_correlation_id,
    set_message_id,
    set_reply_to,
    set_tenant_id,
)
from motadata_py_sdk.events.utils._errors import (
    ConfigError,
    ErrAlreadyConnected,
    ErrAuthExpired,
    ErrAuthFailed,
    ErrCircuitOpen,
    ErrClosed,
    ErrConnectionClosed,
    ErrConnectionTimeout,
    ErrDeserializationFailed,
    ErrDuplicateMsg,
    ErrInvalidArgument,
    ErrInvalidConfig,
    ErrInvalidCredentials,
    ErrInvalidMessage,
    ErrInvalidSubject,
    ErrJetStreamNotEnabled,
    ErrMaxMessagesExceeded,
    ErrMessageTooLarge,
    ErrMissingConfig,
    ErrNoAck,
    ErrNoMessages,
    ErrNoReply,
    ErrNotConnected,
    Error,
    ErrPermissionDenied,
    ErrPublishFailed,
    ErrPublishTimeout,
    ErrRateLimitExceeded,
    ErrReconnectFailed,
    ErrRequestTimeout,
    ErrSerializationFailed,
    ErrShutdownInProgress,
    ErrStreamNotFound,
    ErrSubscriptionClosed,
    ErrSubscriptionInvalid,
    ErrTenantDisconnected,
    ErrTenantExists,
    ErrTenantNotFound,
    EventsError,
    MultiError,
    SerializationError,
    TenantError,
    ValidationError,
)

__all__ = [
    # Constants
    "CONTENT_TYPE_JSON",
    "CONTENT_TYPE_MSGPACK",
    "CONTENT_TYPE_OCTET_STREAM",
    "CONTENT_TYPE_PROTOBUF",
    "CONTENT_TYPE_TEXT_PLAIN",
    # Root + wrappers
    "ConfigError",
    "DefaultSeparator",
    # 25 retryable sentinels
    "ErrAlreadyConnected",
    "ErrAuthExpired",
    "ErrAuthFailed",
    # Fail-fast wrapper sentinels (CONV-12)
    "ErrCircuitOpen",
    # 9 non-retryable sentinels
    "ErrClosed",
    "ErrConnectionClosed",
    "ErrConnectionTimeout",
    "ErrDeserializationFailed",
    "ErrDuplicateMsg",
    "ErrInvalidArgument",
    "ErrInvalidConfig",
    "ErrInvalidCredentials",
    "ErrInvalidMessage",
    "ErrInvalidSubject",
    "ErrJetStreamNotEnabled",
    "ErrMaxMessagesExceeded",
    "ErrMessageTooLarge",
    "ErrMissingConfig",
    "ErrNoAck",
    "ErrNoMessages",
    "ErrNoReply",
    "ErrNotConnected",
    "ErrPermissionDenied",
    "ErrPublishFailed",
    "ErrPublishTimeout",
    "ErrRateLimitExceeded",
    "ErrReconnectFailed",
    "ErrRequestTimeout",
    "ErrSerializationFailed",
    "ErrShutdownInProgress",
    "ErrStreamNotFound",
    "ErrSubscriptionClosed",
    "ErrSubscriptionInvalid",
    "ErrTenantDisconnected",
    "ErrTenantExists",
    "ErrTenantNotFound",
    "Error",
    "EventsError",
    "MaxSubjectLength",
    "MaxTenantIDLength",
    "MultiError",
    "SerializationError",
    "TenantError",
    "ValidationError",
    "WildcardMulti",
    "WildcardSingle",
    # Context helpers
    "get_correlation_id",
    "get_message_id",
    "get_reply_to",
    "get_tenant_id",
    # Classifiers
    "is_retryable",
    "is_temporary",
    "set_correlation_id",
    "set_message_id",
    "set_reply_to",
    "set_tenant_id",
]
