"""Byte-exact tests for the 15 ``HEADER_*`` constants (TPRD §4.1, §5.4 check 1).

These strings are the wire contract. ANY edit to a value here is a wire-break
that the Go SDK and the Python SDK both observe; treat changes as SemVer
major (CONV-12 rule for header keys; D5 lock).

The 15 constants and their byte-exact values come from TPRD §4.1; they are
also reproduced verbatim in ``runs/nats-py-v1/design/api.py.stub`` lines
480-494. This test parametrizes over the full 15-row table so a single
typo in any constant fails loudly.

[traces-to: TPRD-§4.1]
[traces-to: TPRD-§5.4-check-1]
"""

from __future__ import annotations

import pytest

from motadata_py_sdk.events.core import (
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

# (constant_object, expected_byte_exact_string).  Order mirrors §4.1.
HEADER_CONSTANTS: list[tuple[str, str]] = [
    (HEADER_CONTENT_TYPE, "Content-Type"),
    (HEADER_MESSAGE_ID, "Nats-Msg-Id"),
    (HEADER_CORRELATION_ID, "Correlation-ID"),
    (HEADER_TENANT_ID, "X-Tenant-ID"),
    (HEADER_TRACE_ID, "X-Trace-ID"),
    (HEADER_SPAN_ID, "X-Span-ID"),
    (HEADER_TRACEPARENT, "traceparent"),
    (HEADER_TRACESTATE, "tracestate"),
    (HEADER_B3_TRACE_ID, "X-B3-TraceId"),
    (HEADER_B3_SPAN_ID, "X-B3-SpanId"),
    (HEADER_B3_SAMPLED, "X-B3-Sampled"),
    (HEADER_B3_PARENT_SPAN_ID, "X-B3-ParentSpanId"),
    (HEADER_REPLY_TO, "X-Reply-To"),
    (HEADER_STATUS_CODE, "X-Status-Code"),
    (HEADER_MESSAGE, "X-Message"),
]


@pytest.mark.parametrize(("actual", "expected"), HEADER_CONSTANTS)
def test_header_constant_byte_exact(actual: str, expected: str) -> None:
    """Each ``HEADER_*`` constant equals its TPRD §4.1 wire string byte-exact."""
    assert actual == expected
    # Belt-and-suspenders: equal as bytes too (catches any unicode look-alikes).
    assert actual.encode("utf-8") == expected.encode("utf-8")


def test_all_15_headers_exposed() -> None:
    """Exactly 15 ``HEADER_*`` constants are exposed at the package surface
    (TPRD §5.4 check 1: 15 header constants, byte-exact)."""
    from motadata_py_sdk.events import core as core_pkg

    header_names = [n for n in dir(core_pkg) if n.startswith("HEADER_")]
    assert len(header_names) == 15, (
        f"expected 15 HEADER_* constants, found {len(header_names)}: {sorted(header_names)}"
    )


def test_header_keys_are_unique() -> None:
    """No two ``HEADER_*`` constants resolve to the same wire string."""
    values = [v for _, v in HEADER_CONSTANTS]
    assert len(values) == len(set(values)), (
        f"duplicate header values: {sorted(values)}"
    )
