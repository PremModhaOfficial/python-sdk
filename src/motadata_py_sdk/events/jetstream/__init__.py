"""Public surface of ``motadata_py_sdk.events.jetstream`` (TPRD §7).

Slice 5 covers Stream + JsPublisher + Consumer (pull-only); Requester
(§7.4) lands in slice 6.

Re-exports:

* :class:`StreamConfig`, :class:`Stream`, :class:`Retention`,
  :class:`StorageType`, factories ``new_stream`` /
  ``create_or_update_stream`` / ``get_stream`` / ``delete_stream`` /
  ``list_streams`` (TPRD §7.1).
* :class:`JsPublisher`, :class:`PubAck`, factory ``new_js_publisher``
  (TPRD §7.2).
* :class:`Consumer`, :class:`ConsumerConfig`, :class:`TenantConsumerConfig`,
  :class:`MessageBatch`, :class:`JsMsg`, :data:`JsMessageHandler`,
  :class:`DeliverPolicy`, factories ``create_consumer`` /
  ``new_consumer`` / ``create_tenant_consumer`` /
  ``new_tenant_consumer`` / ``get_consumer`` / ``delete_consumer`` /
  ``list_consumers`` / ``consumer_name`` (TPRD §7.3).
* File-scoped defaults (``DEFAULT_FETCH_TIMEOUT``,
  ``DEFAULT_FETCH_HEARTBEAT``, ``DEFAULT_BATCH``, ``DEFAULT_MAX_DELIVER``,
  ``DEFAULT_ACK_WAIT``, ``DEFAULT_MAX_ACK_PENDING``,
  ``DEFAULT_PUBLISH_TIMEOUT``, ``DEFAULT_FLUSH_TIMEOUT``).

[traces-to: TPRD-§7-Module-events-jetstream]
"""

from __future__ import annotations

from motadata_py_sdk.events.jetstream._const import (
    DEFAULT_ACK_WAIT,
    DEFAULT_BATCH,
    DEFAULT_FETCH_HEARTBEAT,
    DEFAULT_FETCH_TIMEOUT,
    DEFAULT_FLUSH_TIMEOUT,
    DEFAULT_MAX_ACK_PENDING,
    DEFAULT_MAX_DELIVER,
    DEFAULT_PUBLISH_TIMEOUT,
)
from motadata_py_sdk.events.jetstream._consumer import (
    Consumer,
    JsMessageHandler,
    JsMsg,
    MessageBatch,
    MessageHandler,
)
from motadata_py_sdk.events.jetstream._consumer_config import (
    ConsumerConfig,
    DeliverPolicy,
    TenantConsumerConfig,
    consumer_name,
)
from motadata_py_sdk.events.jetstream._factory import (
    create_consumer,
    create_or_update_stream,
    create_stream,
    create_tenant_consumer,
    delete_consumer,
    delete_stream,
    get_consumer,
    get_stream,
    list_consumers,
    list_streams,
    new_consumer,
    new_js_publisher,
    new_stream,
    new_tenant_consumer,
)
from motadata_py_sdk.events.jetstream._js_publisher import (
    JsPublisher,
    PubAck,
)
from motadata_py_sdk.events.jetstream._stream import Stream
from motadata_py_sdk.events.jetstream._stream_config import (
    Retention,
    StorageType,
    StreamConfig,
)

__all__ = [
    "DEFAULT_ACK_WAIT",
    "DEFAULT_BATCH",
    "DEFAULT_FETCH_HEARTBEAT",
    "DEFAULT_FETCH_TIMEOUT",
    "DEFAULT_FLUSH_TIMEOUT",
    "DEFAULT_MAX_ACK_PENDING",
    "DEFAULT_MAX_DELIVER",
    "DEFAULT_PUBLISH_TIMEOUT",
    "Consumer",
    "ConsumerConfig",
    "DeliverPolicy",
    "JsMessageHandler",
    "JsMsg",
    "JsPublisher",
    "MessageBatch",
    "MessageHandler",
    "PubAck",
    "Retention",
    "Stream",
    "StorageType",
    "StreamConfig",
    "TenantConsumerConfig",
    "consumer_name",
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
