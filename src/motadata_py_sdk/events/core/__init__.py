"""Public surface of ``motadata_py_sdk.events.core`` (TPRD §5).

Pure-contract package. No I/O. Defines:

  * 15 byte-exact ``HEADER_*`` constants (TPRD §4.1).
  * 2 dataclasses: ``TraceContext`` (frozen+slots) and ``Metadata`` (slots).
  * 5 Protocols: ``Publisher``, ``Subscriber``, ``Subscription``, ``NatsMsg``,
    ``Context`` (TPRD §5.2).
  * 1 callable type alias: ``MessageHandler``.
  * 6 ContextVar slot pairs (12 set/get helpers): ``tenant_id``,
    ``correlation_id``, ``message_id``, ``reply_to`` (re-exported from
    ``events.utils._context`` so there is ONE ``ContextVar`` per slot
    SDK-wide); ``trace_context``, ``metadata`` (owned here).
  * 3 wire-protocol bridge functions: ``extract_headers`` / ``inject_context``
    / ``extract_otel_trace_context`` (TPRD §4.2 + §5.1).

Bug-mirrors (per scope.md MIRROR list and TPRD §4.2 known issues):

  * ``extract_headers`` does NOT serialize ``Metadata.timestamp`` /
    ``Metadata.custom``.
  * ``extract_headers`` OTel-active path emits 32-hex span IDs (mirror Go Q4).
  * ``inject_context`` does NOT parse ``traceparent`` (mirror Go bug).
  * ``X-B3-ParentSpanId`` is declared but never written or read.

[traces-to: TPRD-§5-Module-events-core]
"""

from __future__ import annotations

from motadata_py_sdk.events.core._context import (
    get_metadata,
    get_trace_context,
    set_metadata,
    set_trace_context,
)
from motadata_py_sdk.events.core._extract_inject import (
    extract_headers,
    extract_otel_trace_context,
    inject_context,
)
from motadata_py_sdk.events.core._headers import (
    HEADER_B3_PARENT_SPAN_ID,
    HEADER_B3_SAMPLED,
    HEADER_B3_SPAN_ID,
    HEADER_B3_TRACE_ID,
    HEADER_CONTENT_TYPE,
    HEADER_CORRELATION_ID,
    HEADER_MESSAGE,
    HEADER_MESSAGE_ID,
    HEADER_REPLY_TO,
    HEADER_SPAN_ID,
    HEADER_STATUS_CODE,
    HEADER_TENANT_ID,
    HEADER_TRACE_ID,
    HEADER_TRACEPARENT,
    HEADER_TRACESTATE,
)
from motadata_py_sdk.events.core._interfaces import (
    Context,
    MessageHandler,
    NatsMsg,
    Publisher,
    Subscriber,
    Subscription,
)
from motadata_py_sdk.events.core._types import Metadata, TraceContext

# Re-export the 4 string-slot ContextVar helpers from events.utils so callers
# can do `from motadata_py_sdk.events.core import set_tenant_id` (preferred
# import path per TPRD §5.1). There is ONE ContextVar instance per slot,
# shared across the SDK — these are the SAME functions as
# events.utils.set_tenant_id etc.; identity preserved.
from motadata_py_sdk.events.utils import (
    get_correlation_id,
    get_message_id,
    get_reply_to,
    get_tenant_id,
    set_correlation_id,
    set_message_id,
    set_reply_to,
    set_tenant_id,
)

__all__ = [
    "HEADER_B3_PARENT_SPAN_ID",
    "HEADER_B3_SAMPLED",
    "HEADER_B3_SPAN_ID",
    "HEADER_B3_TRACE_ID",
    "HEADER_CONTENT_TYPE",
    "HEADER_CORRELATION_ID",
    "HEADER_MESSAGE",
    "HEADER_MESSAGE_ID",
    "HEADER_REPLY_TO",
    "HEADER_SPAN_ID",
    "HEADER_STATUS_CODE",
    "HEADER_TENANT_ID",
    "HEADER_TRACEPARENT",
    "HEADER_TRACESTATE",
    "HEADER_TRACE_ID",
    "Context",
    "MessageHandler",
    "Metadata",
    "NatsMsg",
    "Publisher",
    "Subscriber",
    "Subscription",
    "TraceContext",
    "extract_headers",
    "extract_otel_trace_context",
    "get_correlation_id",
    "get_message_id",
    "get_metadata",
    "get_reply_to",
    "get_tenant_id",
    "get_trace_context",
    "inject_context",
    "set_correlation_id",
    "set_message_id",
    "set_metadata",
    "set_reply_to",
    "set_tenant_id",
    "set_trace_context",
]
