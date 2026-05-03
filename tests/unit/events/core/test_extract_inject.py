"""Byte-exact ``extract_headers`` / ``inject_context`` /
``extract_otel_trace_context`` tests (TPRD §4.2 + §5.1 + §5.4 checks 2-11).

Cross-references:

* ``api.py.stub`` lines 599-639 — declarative spec.
* ``algorithms.md`` §A2 (``extract_headers``) + §A3 (``inject_context``) —
  step-by-step pseudocode this module reproduces verbatim.
* ``input.md`` (TPRD) §5.4 conformance checks 2-11.

Critical bug-mirrors verified here (per ``runs/nats-py-v1/design/scope.md``
MIRROR list and TPRD §4.2 known-issue notes):

* M1: ``extract_headers`` does NOT serialize ``Metadata.timestamp`` or
  ``Metadata.custom``. Setting a ``Metadata`` does NOT auto-populate any
  header — only the individual ``set_tenant_id`` / ``set_correlation_id``
  / ``set_message_id`` slot setters are read.
* M2: ``inject_context`` does NOT parse ``traceparent`` even when present
  (Go's TracingMiddleware does not call propagator.extract on subscribe).
* M3: ``extract_headers`` OTel-active path emits 32-hex span IDs (NOT the
  W3C-spec 16-hex). Mirror Go's known issue Q4.
* M4: ``X-B3-ParentSpanId`` is declared as a constant but never written by
  ``extract_headers`` and never read by ``inject_context``.
* M5: When OTel is active, the manual ``TraceContext`` is NOT consulted —
  OTel wins absolutely.

[traces-to: TPRD-§4.2-extract-headers]
[traces-to: TPRD-§4.2-inject-context]
[traces-to: TPRD-§5.1-ExtractOTELTraceContext]
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC

from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.trace import set_tracer_provider

from motadata_py_sdk.events.core import (
    HEADER_B3_PARENT_SPAN_ID,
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
    Metadata,
    TraceContext,
    extract_headers,
    extract_otel_trace_context,
    get_trace_context,
    inject_context,
    set_correlation_id,
    set_message_id,
    set_metadata,
    set_reply_to,
    set_tenant_id,
    set_trace_context,
)
from motadata_py_sdk.events.core._context import (
    _metadata_var,
    _trace_context_var,
)
from motadata_py_sdk.events.utils._context import (
    _correlation_id_var,
    _message_id_var,
    _reply_to_var,
    _tenant_id_var,
)

# Module-level OTel SDK (one TracerProvider; tracer cached once).
# We attach a real (no-op exporter) SDK TracerProvider so that
# ``trace.get_current_span`` returns NonRecordingSpan when nothing is active
# AND a recording span with valid (non-zero) trace/span IDs when we open one.
_PROVIDER = TracerProvider()
set_tracer_provider(_PROVIDER)
_TRACER = _PROVIDER.get_tracer("test_extract_inject")


@contextmanager
def _isolated_context() -> Iterator[None]:
    """Snapshot then restore all 6 ContextVar slots; ensures each test sees
    a clean slate even if a prior test ``set_*`` leaked through pytest's
    function-scoped context."""
    tokens = [
        _tenant_id_var.set(None),
        _correlation_id_var.set(None),
        _message_id_var.set(None),
        _reply_to_var.set(None),
        _trace_context_var.set(None),
        _metadata_var.set(None),
    ]
    try:
        yield
    finally:
        # Reset in REVERSE order (LIFO) — semantics of ContextVar.reset.
        for var, tok in zip(  # noqa: B905
            [
                _metadata_var,
                _trace_context_var,
                _reply_to_var,
                _message_id_var,
                _correlation_id_var,
                _tenant_id_var,
            ],
            reversed(tokens),
        ):
            var.reset(tok)


# ===========================================================================
# extract_headers — no-context path (check 2 sub-case)
# ===========================================================================


def test_extract_headers_none_input_returns_fresh_dict() -> None:
    """``extract_headers(None)`` returns a fresh empty dict when no slots set."""
    with _isolated_context():
        out = extract_headers(None)
        assert out == {}
        assert isinstance(out, dict)


def test_extract_headers_existing_dict_in_place_when_no_slots() -> None:
    """``extract_headers(headers)`` mutates the passed dict in place
    (per TPRD §5.3: 'nats.Header is mutated in place by extract_headers')."""
    with _isolated_context():
        h: dict[str, str] = {"X-Existing": "v"}
        out = extract_headers(h)
        # Same dict object (mutate in place).
        assert out is h
        # Existing keys preserved.
        assert out["X-Existing"] == "v"


# ===========================================================================
# extract_headers — manual TraceContext path (checks 2, 4)
# ===========================================================================


def test_extract_headers_manual_trace_context_sampled_true() -> None:
    """Manual ``TraceContext{sampled=True}`` → all 5 trace keys + traceparent
    flag '01' + ``X-B3-Sampled = '1'`` (TPRD §5.4 check 2 + check 4 inverse).
    """
    with _isolated_context():
        tc = TraceContext(
            trace_id="0123456789abcdef0123456789abcdef",
            span_id="fedcba9876543210",
            sampled=True,
        )
        set_trace_context(tc)
        h = extract_headers(None)
        assert h[HEADER_TRACE_ID] == tc.trace_id
        assert h[HEADER_B3_TRACE_ID] == tc.trace_id
        assert h[HEADER_SPAN_ID] == tc.span_id
        assert h[HEADER_B3_SPAN_ID] == tc.span_id
        assert h[HEADER_B3_SAMPLED] == "1"
        assert h[HEADER_TRACEPARENT] == f"00-{tc.trace_id}-{tc.span_id}-01"


def test_extract_headers_manual_trace_context_sampled_false() -> None:
    """Manual ``TraceContext{sampled=False}`` → traceparent flag '00' AND
    ``X-B3-Sampled`` is NOT emitted (TPRD §5.4 check 4)."""
    with _isolated_context():
        tc = TraceContext(
            trace_id="0123456789abcdef0123456789abcdef",
            span_id="fedcba9876543210",
            sampled=False,
        )
        set_trace_context(tc)
        h = extract_headers(None)
        assert h[HEADER_TRACEPARENT] == f"00-{tc.trace_id}-{tc.span_id}-00"
        assert HEADER_B3_SAMPLED not in h


def test_extract_headers_manual_trace_context_with_state() -> None:
    """``TraceContext.state != ''`` → emits ``tracestate`` header
    (TPRD §5.4 check 5)."""
    with _isolated_context():
        tc = TraceContext(
            trace_id="t",
            span_id="s",
            sampled=True,
            state="vendor=v",
        )
        set_trace_context(tc)
        h = extract_headers(None)
        assert h[HEADER_TRACESTATE] == "vendor=v"


def test_extract_headers_manual_trace_context_no_state() -> None:
    """``TraceContext.state == ''`` → no ``tracestate`` header."""
    with _isolated_context():
        tc = TraceContext(trace_id="t", span_id="s", sampled=True, state="")
        set_trace_context(tc)
        h = extract_headers(None)
        assert HEADER_TRACESTATE not in h


# ===========================================================================
# extract_headers — OTel-active path (check 3)
# ===========================================================================


def test_extract_headers_otel_active_writes_all_5_trace_keys() -> None:
    """OTel-active: ``X-Trace-ID`` + ``X-Span-ID`` + ``X-B3-TraceId`` +
    ``X-B3-SpanId`` + ``X-B3-Sampled='1'`` + ``traceparent='00-<T>-<S>-01'``
    (TPRD §5.4 check 3)."""
    with _isolated_context():
        with _TRACER.start_as_current_span("test_otel"):
            sc = trace.get_current_span().get_span_context()
            assert sc.is_valid, "SDK provider must yield a recording span"
            h = extract_headers(None)

        # All 5 trace keys present.
        assert HEADER_TRACE_ID in h
        assert HEADER_SPAN_ID in h
        assert HEADER_B3_TRACE_ID in h
        assert HEADER_B3_SPAN_ID in h
        assert h[HEADER_B3_SAMPLED] == "1"
        # traceparent format: 00-<32hex trace>-<32hex span>-01.
        # M3: span IDs are 32-hex (mirror Go's known issue Q4).
        tp = h[HEADER_TRACEPARENT]
        parts = tp.split("-")
        assert len(parts) == 4
        assert parts[0] == "00"
        assert parts[3] == "01"
        # X-B3-TraceId == X-Trace-ID; X-B3-SpanId == X-Span-ID.
        assert h[HEADER_TRACE_ID] == h[HEADER_B3_TRACE_ID]
        assert h[HEADER_SPAN_ID] == h[HEADER_B3_SPAN_ID]


def test_extract_headers_otel_active_emits_32_hex_span_id_mirror_go_bug() -> None:
    """Mirror Go: span_id is 32-hex (not the W3C-spec 16-hex). Known issue
    Q4 in TPRD §5.1; test name documents the deliberate bug-mirror."""
    with _isolated_context():
        with _TRACER.start_as_current_span("test_otel"):
            h = extract_headers(None)
        # span_id is 32 hex chars — MIRROR Go bug. Spec expects 16.
        assert len(h[HEADER_SPAN_ID]) == 32
        assert len(h[HEADER_B3_SPAN_ID]) == 32
        # trace_id is also 32-hex (matches W3C spec).
        assert len(h[HEADER_TRACE_ID]) == 32


def test_extract_headers_otel_active_ignores_manual_trace_context() -> None:
    """M5: When OTel is active, manual ``TraceContext`` from the contextvar
    is NOT consulted (algorithms.md §A2: 'returns immediately; manual
    TraceContext NOT consulted')."""
    with _isolated_context():
        manual = TraceContext(
            trace_id="manual-trace-id-should-not-appear",
            span_id="manual-span",
            sampled=False,
            state="manual=v",
        )
        set_trace_context(manual)
        with _TRACER.start_as_current_span("test_otel"):
            h = extract_headers(None)

        assert h[HEADER_TRACE_ID] != manual.trace_id
        assert h[HEADER_SPAN_ID] != manual.span_id
        # OTel-active never emits tracestate (only the manual path does).
        assert HEADER_TRACESTATE not in h


# ===========================================================================
# extract_headers — non-trace slot writes (basic order coverage)
# ===========================================================================


def test_extract_headers_writes_tenant_correlation_message_reply() -> None:
    """tenant_id + correlation_id + message_id + reply_to all written under
    their TPRD §4.1 wire keys."""
    with _isolated_context():
        set_tenant_id("tenant-a")
        set_correlation_id("corr-1")
        set_message_id("msg-1")
        set_reply_to("subj.reply")
        h = extract_headers(None)
        assert h[HEADER_TENANT_ID] == "tenant-a"
        assert h[HEADER_CORRELATION_ID] == "corr-1"
        assert h[HEADER_MESSAGE_ID] == "msg-1"
        assert h[HEADER_REPLY_TO] == "subj.reply"


def test_extract_headers_omits_unset_slots() -> None:
    """Empty/unset slots produce NO headers (test for the truthy-guard
    in algorithms.md §A2: ``if (tid := get_tenant_id())``)."""
    with _isolated_context():
        h = extract_headers(None)
        assert HEADER_TENANT_ID not in h
        assert HEADER_CORRELATION_ID not in h
        assert HEADER_MESSAGE_ID not in h
        assert HEADER_REPLY_TO not in h


# ===========================================================================
# extract_headers — bug-mirror M1: Metadata.timestamp + custom NOT serialized
# (TPRD §5.4 check 10)
# ===========================================================================


def test_extract_headers_does_not_serialize_metadata_timestamp_or_custom() -> None:
    """M1: setting a ``Metadata`` populates NO headers (TPRD §5.4 check 10).
    Only the individual slot setters (``set_tenant_id`` etc.) are read."""
    with _isolated_context():
        from datetime import datetime

        set_metadata(
            Metadata(
                tenant_id="md-tenant",  # NOT propagated; only set_tenant_id is read
                correlation_id="md-corr",
                message_id="md-msg",
                timestamp=datetime(2026, 1, 1, tzinfo=UTC),
                custom={"k1": "v1", "k2": "v2"},
            ),
        )
        h = extract_headers(None)
        # No header carries the Metadata.* values.
        assert HEADER_TENANT_ID not in h
        assert HEADER_CORRELATION_ID not in h
        assert HEADER_MESSAGE_ID not in h
        # No timestamp header exists; assert no key contains a date string.
        for v in h.values():
            assert "2026-01-01" not in v
        # No custom keys propagated (would appear as their own keys).
        assert "k1" not in h
        assert "k2" not in h


# ===========================================================================
# extract_headers — bug-mirror M4: X-B3-ParentSpanId never written
# ===========================================================================


def test_extract_headers_never_writes_x_b3_parent_span_id() -> None:
    """M4: ``X-B3-ParentSpanId`` is declared as a constant but never written
    by ``extract_headers`` on any code path."""
    with _isolated_context():
        # Manual path.
        set_trace_context(TraceContext(trace_id="t", span_id="s", sampled=True))
        h_manual = extract_headers(None)
        assert HEADER_B3_PARENT_SPAN_ID not in h_manual

    with _isolated_context():
        # OTel-active path.
        with _TRACER.start_as_current_span("test_otel"):
            h_otel = extract_headers(None)
        assert HEADER_B3_PARENT_SPAN_ID not in h_otel


# ===========================================================================
# inject_context — happy path (checks 6, 7, 9)
# ===========================================================================


def test_inject_context_none_is_noop() -> None:
    """``inject_context(None)`` returns the ctx unchanged (TPRD §5.4 check 9)."""
    with _isolated_context():
        # All slots start None; calling inject_context(None) MUST not raise
        # and MUST not populate anything.
        inject_context(None)
        assert get_trace_context() is None


def test_inject_context_x_trace_id_x_span_id_sampled_1() -> None:
    """``inject_context({X-Trace-ID, X-Span-ID, X-B3-Sampled='1'})`` populates
    a TraceContext with sampled=True (TPRD §5.4 check 6)."""
    with _isolated_context():
        inject_context({
            HEADER_TRACE_ID: "trace-abc",
            HEADER_SPAN_ID: "span-xyz",
            HEADER_B3_SAMPLED: "1",
        })
        tc = get_trace_context()
        assert tc is not None
        assert tc.trace_id == "trace-abc"
        assert tc.span_id == "span-xyz"
        assert tc.sampled is True


def test_inject_context_x_b3_sampled_true_string_also_accepted() -> None:
    """``X-B3-Sampled='true'`` ALSO yields sampled=True (TPRD §5.4 check 6).
    """
    with _isolated_context():
        inject_context({
            HEADER_TRACE_ID: "t",
            HEADER_SPAN_ID: "s",
            HEADER_B3_SAMPLED: "true",
        })
        tc = get_trace_context()
        assert tc is not None
        assert tc.sampled is True


def test_inject_context_x_b3_sampled_other_value_yields_false() -> None:
    """Anything other than '1' or 'true' yields sampled=False."""
    with _isolated_context():
        inject_context({
            HEADER_TRACE_ID: "t",
            HEADER_SPAN_ID: "s",
            HEADER_B3_SAMPLED: "0",
        })
        tc = get_trace_context()
        assert tc is not None
        assert tc.sampled is False


def test_inject_context_falls_back_to_b3_keys() -> None:
    """When ``X-Trace-ID`` / ``X-Span-ID`` are absent, ``X-B3-TraceId`` /
    ``X-B3-SpanId`` are read instead (TPRD §5.4 check 7)."""
    with _isolated_context():
        inject_context({
            HEADER_B3_TRACE_ID: "b3trace",
            HEADER_B3_SPAN_ID: "b3span",
        })
        tc = get_trace_context()
        assert tc is not None
        assert tc.trace_id == "b3trace"
        assert tc.span_id == "b3span"


def test_inject_context_x_keys_take_precedence_over_b3() -> None:
    """When BOTH are present, ``X-Trace-ID`` / ``X-Span-ID`` win
    (algorithms.md §A3: ``or`` short-circuits to first truthy)."""
    with _isolated_context():
        inject_context({
            HEADER_TRACE_ID: "x-wins",
            HEADER_B3_TRACE_ID: "b3-loses",
            HEADER_SPAN_ID: "x-span-wins",
            HEADER_B3_SPAN_ID: "b3-span-loses",
        })
        tc = get_trace_context()
        assert tc is not None
        assert tc.trace_id == "x-wins"
        assert tc.span_id == "x-span-wins"


def test_inject_context_with_tracestate() -> None:
    """``tracestate`` header is copied into ``TraceContext.state``."""
    with _isolated_context():
        inject_context({
            HEADER_TRACE_ID: "t",
            HEADER_SPAN_ID: "s",
            HEADER_TRACESTATE: "vendor=v",
        })
        tc = get_trace_context()
        assert tc is not None
        assert tc.state == "vendor=v"


def test_inject_context_no_trace_or_span_id_no_trace_context_set() -> None:
    """When NEITHER trace_id NOR span_id is present, NO TraceContext is set
    (algorithms.md §A3: ``if trace_id or span_id``)."""
    with _isolated_context():
        inject_context({HEADER_TENANT_ID: "t"})
        assert get_trace_context() is None


def test_inject_context_writes_to_str_slots() -> None:
    """tenant + correlation + message + reply slots set from headers."""
    from motadata_py_sdk.events.utils._context import (
        _correlation_id_var,
        _message_id_var,
        _reply_to_var,
        _tenant_id_var,
    )

    with _isolated_context():
        inject_context({
            HEADER_TENANT_ID: "tt",
            HEADER_CORRELATION_ID: "cc",
            HEADER_MESSAGE_ID: "mm",
            HEADER_REPLY_TO: "rr",
        })
        assert _tenant_id_var.get() == "tt"
        assert _correlation_id_var.get() == "cc"
        assert _message_id_var.get() == "mm"
        assert _reply_to_var.get() == "rr"


# ===========================================================================
# inject_context — bug-mirror M2: traceparent NOT parsed (check 8)
# ===========================================================================


def test_inject_context_does_not_parse_traceparent_mirror_go_bug() -> None:
    """M2: When ONLY ``traceparent`` is present (no X-Trace-ID / X-B3-*),
    inject_context does NOT populate TraceContext. Mirror Go's
    TracingMiddleware not calling propagator.extract on subscribe.
    TPRD §5.4 check 8 + scope.md MIRROR list."""
    with _isolated_context():
        inject_context({
            HEADER_TRACEPARENT: (
                "00-0123456789abcdef0123456789abcdef-fedcba9876543210-01"
            ),
        })
        assert get_trace_context() is None, (
            "extract_headers should NOT auto-parse traceparent (mirror Go bug)"
        )


# ===========================================================================
# Round-trip: extract_headers then inject_context produces identical context
# ===========================================================================


def test_round_trip_manual_trace_context() -> None:
    """Extract from a ctx with manual TraceContext + tenant/corr/msg/reply →
    feed those headers back through inject_context → all 6 slots match."""
    with _isolated_context():
        # Set up sender-side context.
        set_trace_context(TraceContext(
            trace_id="t1234",
            span_id="s5678",
            sampled=True,
            state="vendor=v",
        ))
        set_tenant_id("tnt")
        set_correlation_id("crl")
        set_message_id("msg")
        set_reply_to("rpy")
        wire = extract_headers(None)

    # Now inject in a fresh context (receiver-side).
    with _isolated_context():
        inject_context(wire)
        tc = get_trace_context()
        assert tc is not None
        assert tc.trace_id == "t1234"
        assert tc.span_id == "s5678"
        assert tc.sampled is True
        assert tc.state == "vendor=v"
        from motadata_py_sdk.events.utils._context import (
            _correlation_id_var,
            _message_id_var,
            _reply_to_var,
            _tenant_id_var,
        )

        assert _tenant_id_var.get() == "tnt"
        assert _correlation_id_var.get() == "crl"
        assert _message_id_var.get() == "msg"
        assert _reply_to_var.get() == "rpy"


# ===========================================================================
# extract_otel_trace_context (TPRD §5.1)
# ===========================================================================


def test_extract_otel_trace_context_returns_none_when_no_active_span() -> None:
    """No active span → returns None (TPRD §5.1)."""
    with _isolated_context():
        # Outside any start_as_current_span.
        assert extract_otel_trace_context() is None


def test_extract_otel_trace_context_returns_trace_context_when_active() -> None:
    """Active recording span → returns TraceContext{trace_id, span_id, sampled=True}.
    """
    with _isolated_context():
        with _TRACER.start_as_current_span("test_extract"):
            tc = extract_otel_trace_context()
        assert tc is not None
        assert tc.trace_id != ""
        assert tc.span_id != ""
        assert tc.sampled is True
        # Same Mirror-Go-bug span-id-32-hex behavior.
        assert len(tc.trace_id) == 32
        assert len(tc.span_id) == 32


# ===========================================================================
# extract_headers ordering smoke check — lexical-vs-spec order
# ===========================================================================


def test_extract_headers_ordering_full_combination() -> None:
    """Smoke check that all 4 non-trace slots + a manual TraceContext{sampled=True}
    + state=''  produce a header dict containing exactly the 9 expected keys
    (4 non-trace + 5 trace). This is the maximally-populated manual path."""
    with _isolated_context():
        set_tenant_id("tt")
        set_trace_context(TraceContext(trace_id="t", span_id="s", sampled=True))
        set_correlation_id("cc")
        set_message_id("mm")
        set_reply_to("rr")
        h = extract_headers(None)
    expected = {
        HEADER_TENANT_ID,
        HEADER_TRACE_ID,
        HEADER_B3_TRACE_ID,
        HEADER_SPAN_ID,
        HEADER_B3_SPAN_ID,
        HEADER_B3_SAMPLED,
        HEADER_TRACEPARENT,
        HEADER_CORRELATION_ID,
        HEADER_MESSAGE_ID,
        HEADER_REPLY_TO,
    }
    assert set(h.keys()) == expected
