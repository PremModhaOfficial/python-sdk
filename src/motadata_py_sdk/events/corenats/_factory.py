"""Module-level factory functions per ``python-class-design`` skill.

Mirrors Go's ``New(cfg) (*Client, error)`` shape: a Config in, a constructed
client out. The factories pull defaults from :class:`CoreNatsConfig` so the
caller has a single canonical knob bag rather than scattered keyword args
on each constructor.

The connection (``nats.aio.client.Client``) stays caller-owned per TPRD §2
invariant 1 — each factory accepts the already-connected ``nc`` plus the
Config (and, for :func:`new_subscriber`, the optional ``on_error`` hook).
This keeps the factories pure (no I/O); side-effecting connection setup
remains the caller's responsibility.

[traces-to: TPRD-§6.1-factories]
[traces-to: TPRD-§6.2-Publisher]
[traces-to: TPRD-§6.3-BatchPublisher]
[traces-to: TPRD-§6.4-Subscriber]
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

from motadata_py_sdk.events.corenats._batch_publisher import BatchPublisher
from motadata_py_sdk.events.corenats._config import CoreNatsConfig
from motadata_py_sdk.events.corenats._publisher import Publisher
from motadata_py_sdk.events.corenats._subscriber import Subscriber


def new_publisher(config: CoreNatsConfig, *, nc: Any) -> Publisher:
    """Build a :class:`Publisher` from a validated :class:`CoreNatsConfig`.

    Args:
        config: validated Config (``__post_init__`` already ran; if the
            caller built it directly, any failed invariant raised
            :class:`ValidationError` at construction).
        nc: caller-owned ``nats.aio.client.Client`` (already connected).
            Required keyword arg to mirror the Go SDK's split between
            "config knobs" and "live connection".

    Returns:
        A ready :class:`Publisher` bound to ``nc`` with
        ``max_payload`` taken from ``config``.

    [traces-to: TPRD-§6.1-factories]
    [traces-to: TPRD-§6.2-Publisher]
    """
    return Publisher(nc=nc, max_payload=config.max_payload)


def new_batch_publisher(
    config: CoreNatsConfig,
    *,
    nc: Any,
    on_flush_error: Callable[[BaseException], None] | None = None,
) -> BatchPublisher:
    """Build a :class:`BatchPublisher` (and its backing :class:`Publisher`).

    The Publisher is constructed inline from the same Config so callers have
    one factory call rather than two; the returned object owns the inner
    Publisher and will close it as part of its own ``close()``.

    Args:
        config: validated Config supplying ``max_payload``,
            ``max_batch_size``, ``flush_interval``, ``concurrent_flush``,
            ``max_flush_workers``.
        nc: caller-owned ``nats.aio.client.Client``.
        on_flush_error: optional sync callback invoked on each exception
            raised by the auto-flush task (TPRD §6.5 check 27). Defaults
            to ``None`` (logs at ERROR).

    Returns:
        A ready :class:`BatchPublisher` whose inner Publisher is bound to
        ``nc`` and whose triggers come from ``config``.

    [traces-to: TPRD-§6.1-factories]
    [traces-to: TPRD-§6.3-BatchPublisher]
    """
    inner = new_publisher(config, nc=nc)
    return BatchPublisher(
        inner,
        max_batch_size=config.max_batch_size,
        flush_interval=config.flush_interval,
        concurrent_flush=config.concurrent_flush,
        max_flush_workers=config.max_flush_workers,
        on_flush_error=on_flush_error,
    )


def new_subscriber(
    config: CoreNatsConfig,
    *,
    nc: Any,
    on_error: Callable[[BaseException], Awaitable[None]] | None = None,
) -> Subscriber:
    """Build a :class:`Subscriber` from a validated :class:`CoreNatsConfig`.

    The Subscriber currently consumes no Config fields; ``config`` is
    accepted (and validated by the caller's construction site) so this
    factory's call shape stays symmetric with :func:`new_publisher` and
    :func:`new_batch_publisher`. Future Config fields (e.g.,
    per-subscription queue defaults, drain-timeout knobs) drop in here
    without a public-API break.

    Args:
        config: validated :class:`CoreNatsConfig` (currently unused; see
            note above).
        nc: caller-owned ``nats.aio.client.Client``.
        on_error: optional async callback invoked from the close path
            whenever a per-sub drain error is caught (DD-1 invariant —
            hook fires BEFORE the WARN log). Default ``None`` preserves
            Go-equivalent silent behavior.

    Returns:
        A ready :class:`Subscriber` bound to ``nc`` with the optional
        ``on_error`` hook installed.

    [traces-to: TPRD-§6.1-factories]
    [traces-to: TPRD-§6.4-Subscriber]
    """
    return Subscriber(nc=nc, on_error=on_error)


__all__ = [
    "new_batch_publisher",
    "new_publisher",
    "new_subscriber",
]
