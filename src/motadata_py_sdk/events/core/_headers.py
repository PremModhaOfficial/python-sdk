"""The 15 byte-exact wire-protocol header constants (TPRD §4.1).

These strings ARE the wire contract. Any value change here is a wire-break
that the Go SDK and the Python SDK both observe; treat changes as SemVer
major (D5 lock; CONV-12 rule for header keys).

Order mirrors TPRD §4.1 exactly. Each constant is ``Final[str]`` so static
type checkers reject reassignment. Test ``test_headers.py`` parametrizes
over the full 15-row table so a single typo fails loudly.

Notes:

* ``HEADER_B3_PARENT_SPAN_ID`` is declared for parity with the Go SDK's
  constant table but is never written by ``extract_headers`` or read by
  ``inject_context``. Mirror Go.
* ``HEADER_TRACEPARENT`` and ``HEADER_TRACESTATE`` use lowercase per
  W3C Trace Context spec; all other headers use the canonical capitalized
  form (matching nats.Header semantics, which lowercases on the wire but
  preserves the SDK-side spelling).

[traces-to: TPRD-§4.1]
"""

from __future__ import annotations

from typing import Final

# --- Group 1: payload-shape headers (TPRD §4.1) ---
HEADER_CONTENT_TYPE: Final[str] = "Content-Type"
"""[traces-to: TPRD-§4.1-Content-Type]"""

HEADER_MESSAGE_ID: Final[str] = "Nats-Msg-Id"
"""[traces-to: TPRD-§4.1-Nats-Msg-Id]"""

HEADER_CORRELATION_ID: Final[str] = "Correlation-ID"
"""[traces-to: TPRD-§4.1-Correlation-ID]"""

HEADER_TENANT_ID: Final[str] = "X-Tenant-ID"
"""[traces-to: TPRD-§4.1-X-Tenant-ID]"""

# --- Group 2: trace-propagation headers (TPRD §4.1) ---
HEADER_TRACE_ID: Final[str] = "X-Trace-ID"
"""[traces-to: TPRD-§4.1-X-Trace-ID]"""

HEADER_SPAN_ID: Final[str] = "X-Span-ID"
"""[traces-to: TPRD-§4.1-X-Span-ID]"""

HEADER_TRACEPARENT: Final[str] = "traceparent"
"""W3C Trace Context. Lowercase per spec.
[traces-to: TPRD-§4.1-traceparent]"""

HEADER_TRACESTATE: Final[str] = "tracestate"
"""W3C Trace Context. Lowercase per spec.
[traces-to: TPRD-§4.1-tracestate]"""

HEADER_B3_TRACE_ID: Final[str] = "X-B3-TraceId"
"""[traces-to: TPRD-§4.1-X-B3-TraceId]"""

HEADER_B3_SPAN_ID: Final[str] = "X-B3-SpanId"
"""[traces-to: TPRD-§4.1-X-B3-SpanId]"""

HEADER_B3_SAMPLED: Final[str] = "X-B3-Sampled"
"""[traces-to: TPRD-§4.1-X-B3-Sampled]"""

HEADER_B3_PARENT_SPAN_ID: Final[str] = "X-B3-ParentSpanId"
"""Declared for parity with Go SDK; never written or read by this package.
[traces-to: TPRD-§4.1-X-B3-ParentSpanId]"""

# --- Group 3: routing / status headers (TPRD §4.1) ---
HEADER_REPLY_TO: Final[str] = "X-Reply-To"
"""[traces-to: TPRD-§4.1-X-Reply-To]"""

HEADER_STATUS_CODE: Final[str] = "X-Status-Code"
"""[traces-to: TPRD-§4.1-X-Status-Code]"""

HEADER_MESSAGE: Final[str] = "X-Message"
"""[traces-to: TPRD-§4.1-X-Message]"""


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
]
