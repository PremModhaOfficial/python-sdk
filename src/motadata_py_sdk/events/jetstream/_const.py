"""Module-level defaults for ``events.jetstream`` (TPRD §7.3).

These constants are file-scoped per the design's matching Go SDK convention
(``DefaultAckWait`` etc. live next to the Consumer impl). Re-exported via
``__init__.py``.

[traces-to: TPRD-§7.3-defaults]
"""

from __future__ import annotations

from typing import Final

# --- 7.2 Publisher (file-scoped knobs) -------------------------------------
DEFAULT_PUBLISH_TIMEOUT: Final[float] = 10.0
"""Publisher applies this if the call site has no deadline (TPRD §7.2)."""

DEFAULT_FLUSH_TIMEOUT: Final[float] = 5.0
"""Used by ``JsPublisher.close`` to bound the underlying ``nc.flush`` call."""

# --- 7.3 Consumer (file-scoped knobs) --------------------------------------
DEFAULT_ACK_WAIT: Final[float] = 30.0
"""ConsumerConfig substitutes this when ``ack_wait == 0`` (TPRD §7.3)."""

DEFAULT_MAX_DELIVER: Final[int] = 5
"""ConsumerConfig substitutes this when ``max_deliver <= 0`` (TPRD §7.3)."""

DEFAULT_MAX_ACK_PENDING: Final[int] = 1000
"""ConsumerConfig substitutes this when ``max_ack_pending <= 0`` (TPRD §7.3)."""

DEFAULT_FETCH_TIMEOUT: Final[float] = 30.0
"""``Consumer.fetch`` / ``Consumer.next`` block bound (TPRD §7.3)."""

DEFAULT_FETCH_HEARTBEAT: Final[float] = 5.0
"""``Consumer.fetch`` server-side keepalive interval (TPRD §7.3)."""

DEFAULT_BATCH: Final[int] = 1
"""``Consumer.next`` batch-of-one shorthand (TPRD §7.3)."""

# --- 7.1 Stream (hard-coded mirrors) ---------------------------------------
HARDCODED_DUPLICATES_WINDOW: Final[float] = 120.0
"""StreamConfig hard-codes ``duplicates = 120s`` (TPRD §7.1, INV-8 mirror)."""

# --- 7.2 OTel scaffolding (slice-9 will wire the actual span) --------------
ATTR_MESSAGING_SYSTEM: Final[str] = "messaging.system"
ATTR_MESSAGING_DESTINATION: Final[str] = "messaging.destination"
ATTR_MESSAGING_OPERATION: Final[str] = "messaging.operation"
ATTR_MESSAGING_OPERATION_NAME: Final[str] = "messaging.operation.name"
"""W3C semantic-conv attribute names emitted by JsPublisher / Consumer
(TPRD §15.28)."""

SPAN_JETSTREAM_PUBLISH: Final[str] = "jetstream.publish"
"""Span name for ``JsPublisher.publish`` / ``publish_async`` (TPRD §15.28)."""

SPAN_JETSTREAM_RECEIVE: Final[str] = "jetstream.receive"
"""Span name for ``Consumer.start`` per-msg dispatch (TPRD §15.28)."""

SPAN_STREAM_CREATE: Final[str] = "stream.create"
SPAN_STREAM_CREATE_OR_UPDATE: Final[str] = "stream.create_or_update"
SPAN_STREAM_PURGE: Final[str] = "stream.purge"
SPAN_STREAM_DELETE: Final[str] = "stream.delete"
"""Stream-mgmt span names (TPRD §7.1)."""


__all__ = [
    "ATTR_MESSAGING_DESTINATION",
    "ATTR_MESSAGING_OPERATION",
    "ATTR_MESSAGING_OPERATION_NAME",
    "ATTR_MESSAGING_SYSTEM",
    "DEFAULT_ACK_WAIT",
    "DEFAULT_BATCH",
    "DEFAULT_FETCH_HEARTBEAT",
    "DEFAULT_FETCH_TIMEOUT",
    "DEFAULT_FLUSH_TIMEOUT",
    "DEFAULT_MAX_ACK_PENDING",
    "DEFAULT_MAX_DELIVER",
    "DEFAULT_PUBLISH_TIMEOUT",
    "HARDCODED_DUPLICATES_WINDOW",
    "SPAN_JETSTREAM_PUBLISH",
    "SPAN_JETSTREAM_RECEIVE",
    "SPAN_STREAM_CREATE",
    "SPAN_STREAM_CREATE_OR_UPDATE",
    "SPAN_STREAM_DELETE",
    "SPAN_STREAM_PURGE",
]
