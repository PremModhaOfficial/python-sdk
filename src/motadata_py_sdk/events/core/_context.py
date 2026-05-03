"""ContextVar slots owned by ``events.core`` (TPRD §5.1).

This module owns 2 slots that ``events.utils`` does NOT:

* ``trace_context`` — holds ``TraceContext | None``
* ``metadata`` — holds ``Metadata | None``

The other 4 slots (``tenant_id``, ``correlation_id``, ``message_id``,
``reply_to``) live in ``events.utils._context``; we re-export them via
direct import below so there is ONE ``ContextVar`` instance per slot,
shared across the SDK (consistent with the events.utils._context module
docstring and ``api.py.stub`` lines 562-590).

Per Go's per-slot ``contextKey int`` pattern: do NOT collapse the slots
into a single dict-valued ``ContextVar`` — that would defeat the per-slot
``Token``-based ``reset`` story (each ``set_*`` returns a Token usable by
``ContextVar.reset`` to undo in nested scopes).

[traces-to: TPRD-§5.1]
"""

from __future__ import annotations

from contextvars import ContextVar, Token

from motadata_py_sdk.events.core._types import Metadata, TraceContext

# --- Slots owned by events.core (NOT events.utils) ---

_trace_context_var: ContextVar[TraceContext | None] = ContextVar(
    "motadata_trace_context", default=None,
)
_metadata_var: ContextVar[Metadata | None] = ContextVar(
    "motadata_metadata", default=None,
)


# --- 5. trace_context ---


def set_trace_context(tc: TraceContext) -> Token[TraceContext | None]:
    """Set the active ``TraceContext`` in the current asyncio context.

    Returns a ``Token`` for ``ContextVar.reset``; mirrors Go's
    ``WithTraceContext(parent, *TraceContext)`` returning a child ``ctx``.

    Args:
        tc: The trace context to bind. Stored by reference (no deep copy);
            ``TraceContext`` is ``frozen=True`` so reference-sharing is safe.

    [traces-to: TPRD-§5.1-WithTraceContext]
    """
    return _trace_context_var.set(tc)


def get_trace_context() -> TraceContext | None:
    """Read the active ``TraceContext`` from the current asyncio context.

    [traces-to: TPRD-§5.1-TraceContextFromContext]
    """
    return _trace_context_var.get()


# --- 6. metadata ---


def set_metadata(meta: Metadata) -> Token[Metadata | None]:
    """Set the active ``Metadata`` in the current asyncio context.

    Returns a ``Token`` for ``ContextVar.reset``.

    Args:
        meta: The metadata to bind. Stored by reference; ``Metadata`` is
            mutable, so callers that mutate in place will see the changes
            via subsequent ``get_metadata`` calls within the same context.

    [traces-to: TPRD-§5.1-WithMetadata]
    """
    return _metadata_var.set(meta)


def get_metadata() -> Metadata | None:
    """Read the active ``Metadata`` from the current asyncio context.

    [traces-to: TPRD-§5.1-MetadataFromContext]
    """
    return _metadata_var.get()


__all__ = [
    "get_metadata",
    "get_trace_context",
    "set_metadata",
    "set_trace_context",
]
