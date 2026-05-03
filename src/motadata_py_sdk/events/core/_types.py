"""``TraceContext`` and ``Metadata`` dataclasses (TPRD §5.1).

* ``TraceContext`` is ``frozen=True, slots=True`` — immutable + memory-cheap.
  Two trace contexts with identical fields compare equal and hash to the
  same value.
* ``Metadata`` is ``slots=True`` (mutable) and aggregates an in-process bag
  of caller-supplied annotations. NOT a wire schema.

GAP MIRRORED (TPRD §4.2 known issue): ``ExtractHeaders`` does NOT serialize
``Metadata.timestamp`` or ``Metadata.custom``. Setting a ``Metadata`` does
not auto-populate any header — only the individual ``with_tenant_id`` /
``with_correlation_id`` / ``with_message_id`` setters are read. Mirror Go.

Validation note: ``Metadata.tenant_id`` is a plain ``str`` here. Format
validation lives at the entry point (``TenantKVStore.__init__`` etc., per
TPRD §15.32) — see CONV-5 in design notes.

[traces-to: TPRD-§5.1]
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime


@dataclass(frozen=True, slots=True)
class TraceContext:
    """W3C-shaped trace identifiers.

    ``span_id`` is nominally 16-hex per W3C, but the Go SDK emits 32-hex
    (Known issue Q4); we mirror that — store as-received, do NOT reformat.

    ``frozen=True`` means instances are immutable + hashable; ``slots=True``
    drops the per-instance ``__dict__`` (one fewer alloc per construction).

    [traces-to: TPRD-§5.1-TraceContext]
    """

    trace_id: str = ""
    span_id: str = ""
    parent_id: str = ""
    """Not populated by ``InjectContext`` currently (mirror Go gap)."""
    sampled: bool = False
    state: str = ""
    """W3C tracestate; arbitrary vendor-specific opaque string."""


@dataclass(slots=True)
class Metadata:
    """In-process aggregate of message-shaped annotations. NOT a wire schema.

    GAP MIRRORED: ``timestamp`` and ``custom`` are NOT auto-serialized to
    headers by ``extract_headers`` (TPRD §4.2 known issue). Setting a
    ``Metadata`` does NOT auto-populate any header — only the individual
    ``set_tenant_id`` / ``set_correlation_id`` / ``set_message_id`` slot
    setters are read.

    ``slots=True`` keeps construction allocation-cheap (no per-instance
    ``__dict__``); ``custom`` uses ``field(default_factory=dict)`` so each
    ``Metadata`` gets a fresh dict (no mutable-default footgun).

    [traces-to: TPRD-§5.1-Metadata]
    """

    tenant_id: str = ""
    correlation_id: str = ""
    message_id: str = ""
    timestamp: datetime | None = None
    custom: dict[str, str] = field(default_factory=dict)


__all__ = [
    "Metadata",
    "TraceContext",
]
