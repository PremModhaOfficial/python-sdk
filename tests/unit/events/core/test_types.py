"""``TraceContext`` + ``Metadata`` dataclass tests (TPRD §5.1).

* ``TraceContext`` MUST be ``@dataclass(frozen=True, slots=True)`` and therefore
  immutable + memory-cheap.
* ``Metadata`` MUST be ``@dataclass(slots=True)`` (mutable; aggregates a
  ``custom`` dict that callers update in place).
* Default factory for ``Metadata.custom`` MUST give a fresh dict per instance
  (not the shared ``{}`` default-arg footgun).
* Field defaults match ``api.py.stub`` lines 497-519 byte-for-byte.

GAP MIRRORED (TPRD §4.2): ``Metadata.timestamp`` and ``Metadata.custom`` are
NOT auto-serialized to headers — that contract is enforced in
``test_headers.py``'s extract_headers tests, NOT here.

This module deliberately does NOT validate ``tenant_id`` / ``correlation_id``
length / format. Per Q1 §15.32 + the events.utils stance on ``set_tenant_id``,
validation lives at the entry point (``TenantKVStore.__init__`` etc.), NOT on
the in-process ``Metadata`` aggregate. Mirror Go: Metadata.tenant_id is plain
``str``.

[traces-to: TPRD-§5.1]
"""

from __future__ import annotations

import dataclasses
from datetime import UTC, datetime

import pytest

from motadata_py_sdk.events.core import Metadata, TraceContext

# ---------------------------------------------------------------------------
# TraceContext
# ---------------------------------------------------------------------------


def test_trace_context_default_construction() -> None:
    """All five fields default to empty/False per ``api.py.stub`` lines 497-507."""
    tc = TraceContext()
    assert tc.trace_id == ""
    assert tc.span_id == ""
    assert tc.parent_id == ""
    assert tc.sampled is False
    assert tc.state == ""


def test_trace_context_full_construction() -> None:
    """All five fields settable by name (kw-args)."""
    tc = TraceContext(
        trace_id="0123456789abcdef0123456789abcdef",
        span_id="0123456789abcdef",
        parent_id="fedcba9876543210",
        sampled=True,
        state="vendor=val",
    )
    assert tc.trace_id == "0123456789abcdef0123456789abcdef"
    assert tc.span_id == "0123456789abcdef"
    assert tc.parent_id == "fedcba9876543210"
    assert tc.sampled is True
    assert tc.state == "vendor=val"


def test_trace_context_is_frozen() -> None:
    """``frozen=True`` — assignment after construction raises FrozenInstanceError."""
    tc = TraceContext(trace_id="abc")
    with pytest.raises(dataclasses.FrozenInstanceError):
        tc.trace_id = "different"  # type: ignore[misc]


def test_trace_context_has_slots() -> None:
    """``slots=True`` — no ``__dict__`` per instance (memory-cheap; Section B
    perf-budget assumes one fewer alloc per TraceContext)."""
    tc = TraceContext()
    assert not hasattr(tc, "__dict__")
    # Sanity: the TraceContext class itself declares __slots__.
    assert hasattr(TraceContext, "__slots__")


def test_trace_context_equality_by_value() -> None:
    """``@dataclass`` provides value-equality automatically; two instances
    with the same fields compare equal."""
    a = TraceContext(trace_id="t", span_id="s", sampled=True)
    b = TraceContext(trace_id="t", span_id="s", sampled=True)
    c = TraceContext(trace_id="t", span_id="s", sampled=False)
    assert a == b
    assert a != c


def test_trace_context_is_hashable_when_frozen() -> None:
    """``frozen=True`` dataclasses are hashable; can be used as dict keys
    or in sets."""
    tc = TraceContext(trace_id="t")
    s = {tc, tc, TraceContext(trace_id="t")}  # de-duped on hash+eq
    assert len(s) == 1


# ---------------------------------------------------------------------------
# Metadata
# ---------------------------------------------------------------------------


def test_metadata_default_construction() -> None:
    """All five fields default per ``api.py.stub`` lines 509-519."""
    m = Metadata()
    assert m.tenant_id == ""
    assert m.correlation_id == ""
    assert m.message_id == ""
    assert m.timestamp is None
    assert m.custom == {}


def test_metadata_full_construction() -> None:
    """All five fields settable by name."""
    ts = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    m = Metadata(
        tenant_id="tenant-a",
        correlation_id="corr-1",
        message_id="msg-1",
        timestamp=ts,
        custom={"k": "v"},
    )
    assert m.tenant_id == "tenant-a"
    assert m.correlation_id == "corr-1"
    assert m.message_id == "msg-1"
    assert m.timestamp == ts
    assert m.custom == {"k": "v"}


def test_metadata_is_mutable() -> None:
    """Mirror Go ``Metadata`` struct (no ``frozen=True`` on this dataclass).
    Callers may mutate fields after construction; in-process aggregate."""
    m = Metadata(tenant_id="t1")
    m.tenant_id = "t2"
    m.custom["k"] = "v"
    assert m.tenant_id == "t2"
    assert m.custom == {"k": "v"}


def test_metadata_has_slots() -> None:
    """``slots=True`` — no ``__dict__`` per instance."""
    m = Metadata()
    assert not hasattr(m, "__dict__")
    assert hasattr(Metadata, "__slots__")


def test_metadata_custom_is_per_instance() -> None:
    """``field(default_factory=dict)`` MUST give each Metadata its own dict;
    the classic mutable-default footgun MUST NOT bite."""
    a = Metadata()
    b = Metadata()
    a.custom["leaked"] = "yes"
    assert "leaked" not in b.custom
    # Stronger: identity check — the two dicts are distinct objects.
    assert a.custom is not b.custom


def test_metadata_equality_by_value() -> None:
    """Two Metadatas with identical fields compare equal (dataclass-generated)."""
    a = Metadata(tenant_id="t", custom={"k": "v"})
    b = Metadata(tenant_id="t", custom={"k": "v"})
    assert a == b


def test_metadata_tenant_id_no_validation_at_dataclass_layer() -> None:
    """Per Q1 §15.32 + CONV-5 fix: ``Metadata.tenant_id`` is a plain ``str``.
    Validation lives at ``TenantKVStore.__init__`` etc., NOT here. The Go SDK
    behaves identically: ``Metadata.TenantID`` is just ``string``.

    Smoke test: assigning a value the regex would reject MUST not raise here.
    """
    # Empty (allowed; default).
    Metadata(tenant_id="")
    # Excessive length (would fail _TENANT_ID_REGEX; OK at this layer).
    long_tid = "x" * 1024
    m = Metadata(tenant_id=long_tid)
    assert m.tenant_id == long_tid
    # Forbidden char per regex (newline; OK at this layer).
    Metadata(tenant_id="bad\ntenant")
