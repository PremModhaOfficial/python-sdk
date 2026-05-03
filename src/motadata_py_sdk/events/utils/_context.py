"""ContextVar slots for tenant / trace / message metadata propagation.

Mirrors Go's per-key ``contextKey int`` pattern: ONE ``ContextVar`` per slot;
do NOT collapse into a single dict-valued ``ContextVar`` — that would defeat
the per-slot ``Token``-based ``reset`` story.

Every ``set_*`` returns the ``Token`` from ``ContextVar.set`` so callers can
``var.reset(token)`` to restore prior state in nested scopes (mirror Go's
``WithTenantID(parent)`` returning a child ``ctx``). Every ``get_*`` returns
``None`` when unset (mirror Go's zero-value ``""`` semantics — Python uses
``Optional[str]`` for explicit absence).

This module lives in events.utils (NOT events.core) so it can be imported by
classifiers / sentinels without dragging events.core's wire-shape dataclasses.
``events.core._context`` re-uses these vars via direct import — there is ONE
``ContextVar`` instance per slot, shared across the SDK.

[traces-to: TPRD-§5.1]
"""

from __future__ import annotations

from contextvars import ContextVar, Token

# --- ContextVar slots (one per logical key; NEVER collapsed) ---

_tenant_id_var: ContextVar[str | None] = ContextVar("motadata_tenant_id", default=None)
_correlation_id_var: ContextVar[str | None] = ContextVar(
    "motadata_correlation_id", default=None
)
_message_id_var: ContextVar[str | None] = ContextVar("motadata_message_id", default=None)
_reply_to_var: ContextVar[str | None] = ContextVar("motadata_reply_to", default=None)


# --- 1. tenant_id ---


def set_tenant_id(tenant_id: str) -> Token[str | None]:
    """Set tenant_id in the current asyncio context.

    Returns a ``Token`` that can be passed to ``ContextVar.reset`` to undo
    the assignment in a nested scope. Mirrors Go's ``WithTenantID(parent, id)``
    returning a child ``ctx``.

    Args:
        tenant_id: The tenant identifier. Accepted as-is; validation lives
            at the entry point (``TenantKVStore.__init__`` per TPRD §15.32),
            NOT here.

    Returns:
        Token usable by ``contextvars.ContextVar.reset``.

    [traces-to: TPRD-§5.1-WithTenantID]
    """
    return _tenant_id_var.set(tenant_id)


def get_tenant_id() -> str | None:
    """Read tenant_id from the current asyncio context.

    Returns:
        The tenant_id set by the closest enclosing ``set_tenant_id`` call,
        or ``None`` if no enclosing scope set one.

    [traces-to: TPRD-§5.1-TenantIDFromContext]
    """
    return _tenant_id_var.get()


# --- 2. correlation_id ---


def set_correlation_id(correlation_id: str) -> Token[str | None]:
    """Set correlation_id in the current asyncio context.

    Returns a ``Token`` for ``ContextVar.reset``. Mirrors Go's
    ``WithCorrelationID(parent, id)``.

    [traces-to: TPRD-§5.1-WithCorrelationID]
    """
    return _correlation_id_var.set(correlation_id)


def get_correlation_id() -> str | None:
    """Read correlation_id from the current asyncio context.

    [traces-to: TPRD-§5.1-CorrelationIDFromContext]
    """
    return _correlation_id_var.get()


# --- 3. message_id ---


def set_message_id(message_id: str) -> Token[str | None]:
    """Set message_id in the current asyncio context.

    [traces-to: TPRD-§5.1-WithMessageID]
    """
    return _message_id_var.set(message_id)


def get_message_id() -> str | None:
    """Read message_id from the current asyncio context.

    [traces-to: TPRD-§5.1-MessageIDFromContext]
    """
    return _message_id_var.get()


# --- 4. reply_to ---


def set_reply_to(reply_to: str) -> Token[str | None]:
    """Set reply_to subject in the current asyncio context.

    [traces-to: TPRD-§5.1-WithReplyTo]
    """
    return _reply_to_var.set(reply_to)


def get_reply_to() -> str | None:
    """Read reply_to subject from the current asyncio context.

    [traces-to: TPRD-§5.1-ReplyToFromContext]
    """
    return _reply_to_var.get()


__all__ = [
    "get_correlation_id",
    "get_message_id",
    "get_reply_to",
    "get_tenant_id",
    "set_correlation_id",
    "set_message_id",
    "set_reply_to",
    "set_tenant_id",
]
