"""``extract_headers`` / ``inject_context`` / ``extract_otel_trace_context``
(TPRD §4.2 + §5.1; algorithms.md §A2 + §A3).

These three functions are the wire-protocol bridge between the in-process
contextvar slots and the on-the-wire NATS header dict. The byte-exact
shape is locked by TPRD §4.2 conformance checks 2-11; ``extract_headers``
ordering REPRODUCES the published step list verbatim and the test suite
parametrizes over it.

Critical bug-mirrors (per scope.md MIRROR list + TPRD §4.2 known issues):

* ``extract_headers`` does NOT serialize ``Metadata.timestamp`` or
  ``Metadata.custom``. Only the per-slot setters are read.
* ``extract_headers`` OTel-active path emits 32-hex span IDs (mirror Go
  Q4); manual TraceContext path emits whatever the caller stored.
* ``extract_headers`` OTel-active path RETURNS IMMEDIATELY after the trace
  block — the manual TraceContext is NOT consulted (algorithms.md §A2).
* ``inject_context`` does NOT parse ``traceparent`` (mirror Go bug).
* ``X-B3-ParentSpanId`` is never written or read.

[traces-to: TPRD-§4.2-extract-headers]
[traces-to: TPRD-§4.2-inject-context]
[traces-to: TPRD-§5.1-ExtractOTELTraceContext]
"""

from __future__ import annotations

from opentelemetry import trace as _otel_trace

from motadata_py_sdk.events.core._context import (
    get_trace_context,
    set_trace_context,
)
from motadata_py_sdk.events.core._headers import (
    HEADER_B3_SAMPLED,
    HEADER_B3_SPAN_ID,
    HEADER_B3_TRACE_ID,
    HEADER_CORRELATION_ID,
    HEADER_MESSAGE_ID,
    HEADER_REPLY_TO,
    HEADER_SPAN_ID,
    HEADER_TENANT_ID,
    HEADER_TRACE_ID,
    HEADER_TRACEPARENT,
    HEADER_TRACESTATE,
)
from motadata_py_sdk.events.core._types import TraceContext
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


def extract_headers(
    headers: dict[str, str] | None,
) -> dict[str, str]:
    """Publisher-side writer: read all 6 contextvar slots and emit per-§4.2 keys.

    Order of operations (REPRODUCES algorithms.md §A2 verbatim):

      1. ``headers = headers or {}`` (mutate in place if caller-supplied).
      2. ``tenant_id`` from ctx → ``X-Tenant-ID``.
      3. Trace headers — OTel-active path takes priority; if a recording span
         is current, emit all 5 trace keys + traceparent (always sampled
         flag ``"01"``) and return immediately. Else if a manual
         ``TraceContext`` is current, emit the same 5 keys + traceparent
         with sampled-conditional ``X-B3-Sampled`` and flag ``"01"``/``"00"``
         and ``tracestate`` if non-empty. Else no-op for trace.
      4. ``correlation_id`` → ``Correlation-ID``.
      5. ``message_id`` → ``Nats-Msg-Id``.
      6. ``reply_to`` → ``X-Reply-To``.

    Args:
        headers: Existing header dict (mutated in place) or ``None``
            (a fresh ``{}`` is allocated and returned).

    Returns:
        The (possibly-newly-allocated) header dict, populated.

    [traces-to: TPRD-§4.2-extract-headers]
    [constraint: wire-exact bench/N/A]
    [constraint: p50 <= 25us | bench/bench_extract_headers_otel_active]
    [constraint: allocs_per_op <= 8 | bench/bench_extract_headers_otel_active]
    """
    h = headers if headers is not None else {}

    # Step 2: tenant_id.
    tid = get_tenant_id()
    if tid:
        h[HEADER_TENANT_ID] = tid

    # Step 3: trace headers — OTel-active path FIRST (algorithms.md §A2).
    span = _otel_trace.get_current_span()
    sc = span.get_span_context()
    if sc.is_valid:
        # OTel-active: emit all 5 trace keys + traceparent. ALWAYS sampled "01".
        # MIRROR Go Q4: span_id formatted as 32-hex (W3C says 16-hex).
        trace_id_hex = format(sc.trace_id, "032x")
        span_id_hex = format(sc.span_id, "032x")
        h[HEADER_TRACE_ID] = trace_id_hex
        h[HEADER_B3_TRACE_ID] = trace_id_hex
        h[HEADER_SPAN_ID] = span_id_hex
        h[HEADER_B3_SPAN_ID] = span_id_hex
        h[HEADER_B3_SAMPLED] = "1"
        h[HEADER_TRACEPARENT] = f"00-{trace_id_hex}-{span_id_hex}-01"
        # NOTE: returns immediately at trace step; manual TraceContext is NOT
        # consulted on the OTel-active path (algorithms.md §A2 lines 110-111).
    else:
        tc = get_trace_context()
        if tc is not None:
            h[HEADER_TRACE_ID] = tc.trace_id
            h[HEADER_B3_TRACE_ID] = tc.trace_id
            h[HEADER_SPAN_ID] = tc.span_id
            h[HEADER_B3_SPAN_ID] = tc.span_id
            if tc.sampled:
                h[HEADER_B3_SAMPLED] = "1"
            flag = "01" if tc.sampled else "00"
            h[HEADER_TRACEPARENT] = f"00-{tc.trace_id}-{tc.span_id}-{flag}"
            if tc.state:
                h[HEADER_TRACESTATE] = tc.state

    # Step 4: correlation_id.
    cid = get_correlation_id()
    if cid:
        h[HEADER_CORRELATION_ID] = cid

    # Step 5: message_id.
    mid = get_message_id()
    if mid:
        h[HEADER_MESSAGE_ID] = mid

    # Step 6: reply_to.
    rt = get_reply_to()
    if rt:
        h[HEADER_REPLY_TO] = rt

    return h


def inject_context(headers: dict[str, str] | None) -> None:
    """Subscriber-side reader: parse ``headers`` into the 6 contextvar slots.

    Order of operations (REPRODUCES algorithms.md §A3 verbatim):

      1. ``headers is None`` → return without changes.
      2. ``X-Tenant-ID`` → ``set_tenant_id``.
      3. Build ``TraceContext`` from ``X-Trace-ID``/``X-B3-TraceId`` +
         ``X-Span-ID``/``X-B3-SpanId`` + ``X-B3-Sampled in ('1','true')``
         + ``tracestate``. If trace_id OR span_id non-empty, set the slot.
      4. ``Correlation-ID`` → ``set_correlation_id``.
      5. ``Nats-Msg-Id`` → ``set_message_id``.
      6. ``X-Reply-To`` → ``set_reply_to``.

    CRITICAL ASYMMETRY: ``traceparent`` is NOT parsed here (mirror Go bug;
    H5-rev-2 confirms MIRROR — TracingMiddleware does NOT call
    ``propagator.extract`` on subscribe).

    Note: this function returns ``None`` (not the new tokens). The
    subscribe-side context is the asyncio task's own contextvars; restoration
    is the caller's responsibility (typically a per-message task that exits
    after the handler completes, dropping the context naturally).

    Args:
        headers: NATS header dict (or ``None`` for no-op).

    [traces-to: TPRD-§4.2-inject-context]
    [constraint: wire-exact bench/N/A]
    """
    if headers is None:
        return

    tid = headers.get(HEADER_TENANT_ID)
    if tid:
        set_tenant_id(tid)

    trace_id = headers.get(HEADER_TRACE_ID) or headers.get(HEADER_B3_TRACE_ID, "")
    span_id = headers.get(HEADER_SPAN_ID) or headers.get(HEADER_B3_SPAN_ID, "")
    sampled = headers.get(HEADER_B3_SAMPLED) in ("1", "true")
    state = headers.get(HEADER_TRACESTATE, "")
    if trace_id or span_id:
        set_trace_context(
            TraceContext(
                trace_id=trace_id,
                span_id=span_id,
                sampled=sampled,
                state=state,
            ),
        )
    # CRITICAL: traceparent is NOT parsed (mirror Go bug; TPRD §5.4 check 8).

    cid = headers.get(HEADER_CORRELATION_ID)
    if cid:
        set_correlation_id(cid)

    mid = headers.get(HEADER_MESSAGE_ID)
    if mid:
        set_message_id(mid)

    rt = headers.get(HEADER_REPLY_TO)
    if rt:
        set_reply_to(rt)


def extract_otel_trace_context() -> TraceContext | None:
    """Read the active OTel span and return a ``TraceContext``.

    Returns:
        ``TraceContext{trace_id, span_id, sampled=True}`` when a recording
        span is current (``span_context.is_valid`` is True); ``None``
        when no active span (both IDs would be zero).

    Note: span_id is formatted as 32-hex (mirror Go Q4 known issue) for
    consistency with ``extract_headers`` OTel-active output.

    [traces-to: TPRD-§5.1-ExtractOTELTraceContext]
    """
    span = _otel_trace.get_current_span()
    sc = span.get_span_context()
    if not sc.is_valid:
        return None
    return TraceContext(
        trace_id=format(sc.trace_id, "032x"),
        span_id=format(sc.span_id, "032x"),
        sampled=True,
    )


__all__ = [
    "extract_headers",
    "extract_otel_trace_context",
    "inject_context",
]
