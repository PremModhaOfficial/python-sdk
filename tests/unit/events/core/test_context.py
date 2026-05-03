"""``events.core._context`` thin-wrap tests (TPRD §5.1).

The ``events.core`` package adds 2 new ContextVar slots that ``events.utils``
does NOT already own:

* ``trace_context`` — holds ``TraceContext | None``
* ``metadata`` — holds ``Metadata | None``

The other 4 slots (``tenant_id``, ``correlation_id``, ``message_id``,
``reply_to``) are owned by ``events.utils._context``; ``events.core``
re-exports them via direct import so there is ONE ``ContextVar`` instance
per slot, shared across the SDK (per ``api.py.stub`` lines 562-590 +
``events/utils/_context.py`` docstring).

[traces-to: TPRD-§5.1]
"""

from __future__ import annotations

import asyncio

import pytest

from motadata_py_sdk.events.core import (
    Metadata,
    TraceContext,
    get_correlation_id,
    get_message_id,
    get_metadata,
    get_reply_to,
    get_tenant_id,
    get_trace_context,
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

# ---------------------------------------------------------------------------
# Re-export identity: events.core's str-slot helpers MUST be the SAME
# functions as events.utils's. If they diverge, the ContextVar instances
# diverge and tenant/correlation/message/reply propagation silently breaks.
# ---------------------------------------------------------------------------


def test_str_slot_helpers_reexported_from_events_utils() -> None:
    """The 4 string-slot set/get pairs are re-exports of events.utils, NOT
    independent definitions. Asserted via function identity (``is``)."""
    from motadata_py_sdk.events.utils import (
        get_correlation_id as utils_get_corr,
    )
    from motadata_py_sdk.events.utils import (
        get_message_id as utils_get_msg,
    )
    from motadata_py_sdk.events.utils import (
        get_reply_to as utils_get_rt,
    )
    from motadata_py_sdk.events.utils import (
        get_tenant_id as utils_get_tid,
    )
    from motadata_py_sdk.events.utils import (
        set_correlation_id as utils_set_corr,
    )
    from motadata_py_sdk.events.utils import (
        set_message_id as utils_set_msg,
    )
    from motadata_py_sdk.events.utils import (
        set_reply_to as utils_set_rt,
    )
    from motadata_py_sdk.events.utils import (
        set_tenant_id as utils_set_tid,
    )

    assert set_tenant_id is utils_set_tid
    assert get_tenant_id is utils_get_tid
    assert set_correlation_id is utils_set_corr
    assert get_correlation_id is utils_get_corr
    assert set_message_id is utils_set_msg
    assert get_message_id is utils_get_msg
    assert set_reply_to is utils_set_rt
    assert get_reply_to is utils_get_rt


# ---------------------------------------------------------------------------
# trace_context slot — owned by events.core
# ---------------------------------------------------------------------------


def test_trace_context_round_trip() -> None:
    tc = TraceContext(trace_id="0123", span_id="89ab", sampled=True)
    token = set_trace_context(tc)
    try:
        got = get_trace_context()
        assert got is not None
        assert got == tc
        # Identity preserved (we don't deep-copy in set_trace_context).
        assert got is tc
    finally:
        _trace_context_var.reset(token)


def test_trace_context_default_none() -> None:
    """Outside any ``set_trace_context`` scope, ``get_trace_context`` is None."""
    assert get_trace_context() is None


def test_trace_context_token_resets() -> None:
    tc1 = TraceContext(trace_id="t1")
    tc2 = TraceContext(trace_id="t2")
    t1 = set_trace_context(tc1)
    try:
        t2 = set_trace_context(tc2)
        try:
            assert get_trace_context() == tc2
        finally:
            _trace_context_var.reset(t2)
        assert get_trace_context() == tc1
    finally:
        _trace_context_var.reset(t1)
    assert get_trace_context() is None


# ---------------------------------------------------------------------------
# metadata slot — owned by events.core
# ---------------------------------------------------------------------------


def test_metadata_round_trip() -> None:
    m = Metadata(tenant_id="t", custom={"k": "v"})
    token = set_metadata(m)
    try:
        got = get_metadata()
        assert got is not None
        assert got == m
        assert got is m  # identity preserved
    finally:
        _metadata_var.reset(token)


def test_metadata_default_none() -> None:
    assert get_metadata() is None


# ---------------------------------------------------------------------------
# Asyncio task isolation — child tasks see parent's value, but child writes
# do NOT leak back to the parent (Go ``ctx`` immutability per goroutine).
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_trace_context_isolated_across_tasks() -> None:
    """A child task setting trace_context does NOT leak back to the parent."""
    parent_tc = TraceContext(trace_id="parent")
    child_tc = TraceContext(trace_id="child")
    token = set_trace_context(parent_tc)

    try:
        async def child() -> TraceContext | None:
            inner = set_trace_context(child_tc)
            try:
                return get_trace_context()
            finally:
                _trace_context_var.reset(inner)

        got = await asyncio.create_task(child())
        assert got == child_tc
        # Parent unchanged.
        assert get_trace_context() == parent_tc
    finally:
        _trace_context_var.reset(token)


@pytest.mark.asyncio
async def test_metadata_isolated_across_tasks() -> None:
    parent_m = Metadata(tenant_id="parent")
    child_m = Metadata(tenant_id="child")
    token = set_metadata(parent_m)
    try:
        async def child() -> Metadata | None:
            inner = set_metadata(child_m)
            try:
                return get_metadata()
            finally:
                _metadata_var.reset(inner)

        got = await asyncio.create_task(child())
        assert got is child_m
        assert get_metadata() is parent_m
    finally:
        _metadata_var.reset(token)
