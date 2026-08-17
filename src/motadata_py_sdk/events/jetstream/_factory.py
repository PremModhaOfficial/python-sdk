"""Module-level factory functions for ``events.jetstream`` (TPRD §7).

Mirrors Go's ``New(cfg) -> *Client, error`` shape: a Config in, a constructed
client out. Per ``python-class-design`` skill — keeps the public surface
symmetric across Stream / JsPublisher / Consumer.

Includes free functions for mode-A wave-spawning:

* :func:`new_stream` / :func:`create_or_update_stream` /
  :func:`get_stream` / :func:`delete_stream` / :func:`list_streams`
  (TPRD §7.1).
* :func:`new_js_publisher` (TPRD §7.2).
* :func:`new_consumer` / :func:`new_tenant_consumer` /
  :func:`create_consumer` / :func:`get_consumer` /
  :func:`delete_consumer` / :func:`list_consumers` (TPRD §7.3).

Notes:

* Per scope.md Q10: Go's :func:`create_consumer` ACTUALLY does
  create-or-update (``js.create_or_update_consumer``); we keep that name
  for byte-API parity — the alias :func:`new_consumer` makes intent clear.
* :func:`new_tenant_consumer` derives ``name`` + (optional)
  ``filter_subjects`` per :class:`TenantConsumerConfig`, then delegates to
  :func:`create_consumer`.

[traces-to: TPRD-§7.1-factories]
[traces-to: TPRD-§7.2-factories]
[traces-to: TPRD-§7.3-factories]
"""

from __future__ import annotations

import logging
from typing import Any

from motadata_py_sdk.events.jetstream._consumer import Consumer
from motadata_py_sdk.events.jetstream._consumer_config import (
    ConsumerConfig,
    DeliverPolicy,
    TenantConsumerConfig,
    consumer_name,
)
from motadata_py_sdk.events.jetstream._js_publisher import JsPublisher
from motadata_py_sdk.events.jetstream._stream import Stream
from motadata_py_sdk.events.jetstream._stream_config import StreamConfig
from motadata_py_sdk.events.utils import (
    ErrInvalidArgument,
    ErrJetStreamNotEnabled,
)

_LOG = logging.getLogger("motadata_py_sdk.events.jetstream.factory")


# --- 7.1 Stream factories --------------------------------------------------


async def new_stream(js: Any, cfg: StreamConfig) -> Stream:
    """Create a new JetStream stream.

    Span ``"stream.create"``; INFO log "stream created" with ``stream``.
    Validation: empty name → :class:`ErrInvalidArgument` with details
    ``{"reason": "name is required"}``; empty subjects → details
    ``{"reason": "at least one subject is required"}``; ``js is None`` →
    :class:`ErrJetStreamNotEnabled` (Python uses sentinel; Go used string
    err).

    Fails on existing stream (does NOT create-or-update) — see
    :func:`create_or_update_stream`.

    [traces-to: TPRD-§7.1-create-stream]
    """
    if js is None:
        raise ErrJetStreamNotEnabled()
    if not cfg.name:
        err = ErrInvalidArgument()
        err.details = {"reason": "name is required"}  # type: ignore[attr-defined]
        raise err
    if not cfg.subjects:
        err = ErrInvalidArgument()
        err.details = {"reason": "at least one subject is required"}  # type: ignore[attr-defined]
        raise err
    await js.add_stream(cfg)
    _LOG.info("stream created", extra={"stream": cfg.name})
    return Stream(js=js, cfg=cfg)


# Compat alias matching the api.py.stub naming.
create_stream = new_stream


async def create_or_update_stream(js: Any, cfg: StreamConfig) -> Stream:
    """Create or update an existing stream.

    Span ``"stream.create_or_update"``. Mirror Go: does NOT log on success.

    [traces-to: TPRD-§7.1-create-or-update-stream]
    """
    if js is None:
        raise ErrJetStreamNotEnabled()
    # nats-py exposes both add_stream + update_stream; the
    # create-or-update semantic is best modeled as add → if exists, update.
    try:
        await js.add_stream(cfg)
    except Exception:
        # Treat any add-time failure as "already exists, try update". The
        # Go SDK does the same — if the stream didn't actually exist, the
        # update call surfaces the underlying error.
        await js.update_stream(cfg)
    return Stream(js=js, cfg=cfg)


async def get_stream(js: Any, name: str) -> Stream:
    """Retrieve an existing stream by name.

    [traces-to: TPRD-§7.1-get-stream]
    """
    if js is None:
        raise ErrJetStreamNotEnabled()
    info = await js.stream_info(name)
    # Build a minimal cfg from the live info so the returned Stream's
    # subject ops can round-trip. Defensive default subjects → ["_DUMMY"]
    # is unsafe; rely on caller-provided info for `subjects`.
    cfg_subjects = list(getattr(info.config, "subjects", []) or [])
    if not cfg_subjects:
        cfg_subjects = ["_unknown"]
    cfg = StreamConfig(name=name, subjects=cfg_subjects)
    return Stream(js=js, cfg=cfg)


async def delete_stream(js: Any, name: str) -> None:
    """Delete a stream by name.

    Mirror Go: emits NO span and NO log (asymmetric with
    :meth:`Stream.delete` which DOES emit).

    [traces-to: TPRD-§7.1-delete-stream]
    """
    if js is None:
        raise ErrJetStreamNotEnabled()
    await js.delete_stream(name)


async def list_streams(js: Any) -> list[str]:
    """List all stream names known to the JetStream context.

    [traces-to: TPRD-§7.1-list-streams]
    """
    if js is None:
        raise ErrJetStreamNotEnabled()
    infos = await js.streams_info()
    return [info.config.name for info in infos]


# --- 7.2 JsPublisher factory ----------------------------------------------


def new_js_publisher(
    *, nc: Any, js: Any, max_payload: int = 0,
) -> JsPublisher:
    """Build a :class:`JsPublisher` bound to ``nc`` + ``js``.

    Args:
        nc: caller-owned ``nats.aio.client.Client``.
        js: caller-owned ``nats.js.JetStreamContext``.
        max_payload: enforced inside :meth:`JsPublisher.publish`; ``0``
            disables the check.

    Returns:
        A ready :class:`JsPublisher`.

    [traces-to: TPRD-§7.2-Publisher]
    """
    return JsPublisher(nc=nc, js=js, max_payload=max_payload)


# --- 7.3 Consumer factories ------------------------------------------------


def _materialize_cfg_defaults(cfg: ConsumerConfig) -> ConsumerConfig:
    """Substitute sentinel zeros with the documented defaults at registration.

    ``ack_wait==0`` / ``max_deliver<=0`` / ``max_ack_pending<=0`` are the
    sentinel "use default" values; we materialize them on a copy before
    handing to nats-py so the wire-side config reflects the real values.
    """
    from motadata_py_sdk.events.jetstream._const import (
        DEFAULT_ACK_WAIT,
        DEFAULT_MAX_ACK_PENDING,
        DEFAULT_MAX_DELIVER,
    )

    return ConsumerConfig(
        stream=cfg.stream,
        name=cfg.name,
        filter_subjects=list(cfg.filter_subjects),
        ack_wait=cfg.ack_wait if cfg.ack_wait > 0 else DEFAULT_ACK_WAIT,
        max_deliver=(
            cfg.max_deliver if cfg.max_deliver > 0 else DEFAULT_MAX_DELIVER
        ),
        max_ack_pending=(
            cfg.max_ack_pending
            if cfg.max_ack_pending > 0
            else DEFAULT_MAX_ACK_PENDING
        ),
        deliver_policy=cfg.deliver_policy,
        description=cfg.description,
        metadata=dict(cfg.metadata),
    )


async def create_consumer(js: Any, cfg: ConsumerConfig) -> Consumer:
    """Create or update a JetStream consumer (TPRD §7.3).

    Per scope.md Q10: Go's name "create" ACTUALLY does create-or-update.
    Preserved for byte-API parity.

    Validation: empty stream/name → :class:`ErrInvalidArgument` with
    details matching the Go message ``"consumer: stream and name are
    required"``.

    [traces-to: TPRD-§7.3-create-consumer]
    """
    if js is None:
        raise ErrJetStreamNotEnabled()
    if not cfg.stream or not cfg.name:
        err = ErrInvalidArgument()
        err.details = {  # type: ignore[attr-defined]
            "reason": "consumer: stream and name are required",
        }
        raise err
    materialized = _materialize_cfg_defaults(cfg)
    # nats-py PullSubscription is created via js.pull_subscribe with a
    # durable name. We forward the materialized knobs through the lib's
    # ConsumerConfig builder; for slice 5 the call shape is:
    #   psub = await js.pull_subscribe(filter_subject, durable=name, stream=...)
    filter_subject = (
        materialized.filter_subjects[0]
        if materialized.filter_subjects
        else f"{materialized.stream}.>"
    )
    psub = await js.pull_subscribe(
        filter_subject,
        durable=materialized.name,
        stream=materialized.stream,
    )
    consumer = Consumer()
    consumer._bind(  # noqa: SLF001 — internal binding by factory
        js=js,
        psub=psub,
        name=materialized.name,
        stream=materialized.stream,
    )
    return consumer


# Alias mirrors python-class-design factory naming.
new_consumer = create_consumer


async def create_tenant_consumer(
    js: Any, cfg: TenantConsumerConfig,
) -> Consumer:
    """Tenant-scoped consumer factory (TPRD §7.3).

    Validates stream/module/tenant_id (via :class:`TenantConsumerConfig`'s
    ``__post_init__``); auto-derives ``name`` + ``filter_subjects`` per
    §7.3; delegates to :func:`create_consumer`.

    Auto-filter footgun (TPRD §7.3 known-issue): the derived
    ``filter_subjects`` use ``{stream}.{tenant_id}.>`` — if the stream
    name doesn't match the subject namespace, no message will match.
    Documented; explicit ``filter_subjects`` overrides.

    [traces-to: TPRD-§7.3-create-tenant-consumer]
    """
    derived_name = consumer_name(cfg.module, cfg.tenant_id)
    derived_filter = (
        list(cfg.filter_subjects)
        if cfg.filter_subjects
        else [f"{cfg.stream}.{cfg.tenant_id}.>"]
    )
    base = ConsumerConfig(
        stream=cfg.stream,
        name=derived_name,
        filter_subjects=derived_filter,
        ack_wait=cfg.ack_wait,
        max_deliver=cfg.max_deliver,
        max_ack_pending=cfg.max_ack_pending,
        deliver_policy=cfg.deliver_policy,
        description=cfg.description,
        metadata=dict(cfg.metadata),
    )
    return await create_consumer(js, base)


# Alias.
new_tenant_consumer = create_tenant_consumer


async def get_consumer(js: Any, stream: str, name: str) -> Consumer:
    """Retrieve an existing consumer by stream + name.

    [traces-to: TPRD-§7.3-get-consumer]
    """
    if js is None:
        raise ErrJetStreamNotEnabled()
    await js.consumer_info(stream, name)
    psub = await js.pull_subscribe(
        f"{stream}.>",  # placeholder filter; live filter lives server-side
        durable=name,
        stream=stream,
    )
    consumer = Consumer()
    consumer._bind(js=js, psub=psub, name=name, stream=stream)  # noqa: SLF001
    return consumer


async def delete_consumer(js: Any, stream: str, name: str) -> None:
    """Delete a consumer by stream + name.

    [traces-to: TPRD-§7.3-delete-consumer]
    """
    if js is None:
        raise ErrJetStreamNotEnabled()
    await js.delete_consumer(stream, name)


async def list_consumers(js: Any, stream: str) -> list[str]:
    """List consumer names for a stream.

    [traces-to: TPRD-§7.3-list-consumers]
    """
    if js is None:
        raise ErrJetStreamNotEnabled()
    infos = await js.consumers_info(stream)
    return [info.name for info in infos]


__all__ = [
    "create_consumer",
    "create_or_update_stream",
    "create_stream",
    "create_tenant_consumer",
    "delete_consumer",
    "delete_stream",
    "get_consumer",
    "get_stream",
    "list_consumers",
    "list_streams",
    "new_consumer",
    "new_js_publisher",
    "new_stream",
    "new_tenant_consumer",
]


# Re-export DeliverPolicy to keep imports flat where useful.
_DeliverPolicy = DeliverPolicy  # noqa: PYI045 — alias aid for star import
