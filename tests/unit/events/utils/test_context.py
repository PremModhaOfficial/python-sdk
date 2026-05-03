"""ContextVar slot tests for ``events.utils._context`` (TPRD §5.1).

Covers:

  * Round-trip: ``set_*`` then ``get_*`` returns what was set.
  * Default ``None`` when no enclosing scope set the slot.
  * ``Token``-based ``reset`` undoes the assignment (mirrors Go's
    ``WithTenantID(parent)`` returning a child ``ctx``).
  * Asyncio-task isolation: a child task sees the parent's value, and
    setting a new value inside the child does NOT leak back to the parent.
    This is the asyncio analog of Go's ``ctx`` immutability per goroutine
    (per the ``python-asyncio-patterns`` skill).

[traces-to: TPRD-§5.1]
"""

from __future__ import annotations

import asyncio

import pytest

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
from motadata_py_sdk.events.utils._context import (
    _correlation_id_var,
    _message_id_var,
    _reply_to_var,
    _tenant_id_var,
)

# --------------------------------------------------------------------------
# 4 slots x 4 round-trip tests, parametrized by setter/getter pair.
# --------------------------------------------------------------------------

SLOTS = [
    ("tenant_id", set_tenant_id, get_tenant_id, _tenant_id_var),
    ("correlation_id", set_correlation_id, get_correlation_id, _correlation_id_var),
    ("message_id", set_message_id, get_message_id, _message_id_var),
    ("reply_to", set_reply_to, get_reply_to, _reply_to_var),
]


@pytest.mark.parametrize(("name", "setter", "getter", "var"), SLOTS)
def test_slot_round_trip(
    name: str,
    setter: object,
    getter: object,
    var: object,
) -> None:
    """``set_<slot>('x')`` followed by ``get_<slot>()`` returns ``'x'``.

    Reset via ``Token`` afterward so the slot returns to its prior state.
    """
    set_fn = setter  # type: ignore[assignment]
    get_fn = getter  # type: ignore[assignment]
    var_obj = var  # type: ignore[assignment]
    token = set_fn(f"{name}_value")  # type: ignore[operator]
    try:
        assert get_fn() == f"{name}_value"  # type: ignore[operator]
    finally:
        var_obj.reset(token)  # type: ignore[attr-defined]
    assert get_fn() is None  # type: ignore[operator]


@pytest.mark.parametrize(("name", "setter", "getter", "var"), SLOTS)
def test_slot_default_none(
    name: str,
    setter: object,
    getter: object,
    var: object,
) -> None:
    """Each ``get_<slot>()`` returns ``None`` when nothing has been set
    in the current context (mirrors Go's zero-value ``""`` semantics —
    Python uses ``Optional[str]`` for explicit absence)."""
    # NOTE: this test runs inside pytest's per-test fresh context, but to
    # be really sure we explicitly assert None without any prior set call.
    _ = name, setter, var  # silence unused-arg
    get_fn = getter  # type: ignore[assignment]
    assert get_fn() is None  # type: ignore[operator]


def test_set_returns_token_for_reset() -> None:
    """``set_*`` returns a ``Token`` that ``ContextVar.reset`` accepts."""
    token = set_tenant_id("a")
    try:
        assert get_tenant_id() == "a"
    finally:
        _tenant_id_var.reset(token)
    assert get_tenant_id() is None


def test_slots_are_independent() -> None:
    """Setting one slot does NOT leak into another (the per-slot
    ``ContextVar`` design from Go's per-key ``contextKey``)."""
    t1 = set_tenant_id("tenant-X")
    t2 = set_correlation_id("corr-Y")
    t3 = set_message_id("msg-Z")
    t4 = set_reply_to("reply-W")
    try:
        assert get_tenant_id() == "tenant-X"
        assert get_correlation_id() == "corr-Y"
        assert get_message_id() == "msg-Z"
        assert get_reply_to() == "reply-W"
    finally:
        _reply_to_var.reset(t4)
        _message_id_var.reset(t3)
        _correlation_id_var.reset(t2)
        _tenant_id_var.reset(t1)


# --------------------------------------------------------------------------
# Asyncio-task isolation (per `python-asyncio-patterns` skill).
# --------------------------------------------------------------------------


async def test_child_task_inherits_parent_context() -> None:
    """A task spawned from inside a ``set_tenant_id('x')`` scope SEES 'x'.

    asyncio's ``Task`` constructor copies the parent's context at task
    creation — this is the standard contextvars-with-asyncio behavior.
    """
    captured: list[str | None] = []

    async def child() -> None:
        captured.append(get_tenant_id())

    token = set_tenant_id("parent-tenant")
    try:
        await asyncio.create_task(child())
    finally:
        _tenant_id_var.reset(token)

    assert captured == ["parent-tenant"]


async def test_child_set_does_not_leak_to_parent() -> None:
    """A child task setting a NEW value in its OWN context does NOT leak
    that value back to the parent task — verifies asyncio's per-task
    context-copy semantics still apply to our ContextVar slots."""

    async def child_sets() -> str | None:
        token = set_tenant_id("child-tenant")
        try:
            return get_tenant_id()
        finally:
            _tenant_id_var.reset(token)

    parent_token = set_tenant_id("parent-tenant")
    try:
        # Parent value:
        assert get_tenant_id() == "parent-tenant"
        child_value = await asyncio.create_task(child_sets())
        # Child saw its own write:
        assert child_value == "child-tenant"
        # Parent UNCHANGED:
        assert get_tenant_id() == "parent-tenant"
    finally:
        _tenant_id_var.reset(parent_token)


async def test_concurrent_tasks_isolated() -> None:
    """Two concurrent tasks each setting their own tenant_id MUST observe
    only their own value — proves no shared mutable state between tasks."""

    async def worker(tag: str) -> str | None:
        token = set_tenant_id(tag)
        try:
            # Force at least one yield so the scheduler interleaves the
            # two tasks — if there were any leak, this is when it would
            # show up.
            await asyncio.sleep(0)
            return get_tenant_id()
        finally:
            _tenant_id_var.reset(token)

    results = await asyncio.gather(worker("alpha"), worker("beta"))
    assert results == ["alpha", "beta"]


async def test_get_in_unset_child_inherits_parent_unset() -> None:
    """A child of an unset parent reads ``None`` for the slot."""
    captured: list[str | None] = []

    async def child() -> None:
        captured.append(get_tenant_id())

    await asyncio.create_task(child())
    assert captured == [None]
