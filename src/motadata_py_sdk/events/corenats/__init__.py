"""Public surface of ``motadata_py_sdk.events.corenats`` (TPRD §6).

Exposes:

* :data:`DEFAULT_REQUEST_TIMEOUT`, :data:`DEFAULT_FLUSH_TIMEOUT`,
  :data:`DEFAULT_MAX_CONCURRENT_FLUSH`,
  :data:`ATTR_MESSAGING_DESTINATION` (TPRD §6.1).
* :class:`Publisher` (TPRD §6.2).
* :class:`BatchPublisher` (TPRD §6.3).
* :class:`Subscriber` (TPRD §6.4) + ``set_error_handler`` (DD-1).
* Type aliases :data:`PublishHandler`, :data:`PublishMiddleware`,
  :data:`SubscribeHandler`, :data:`SubscribeMiddleware`.

Mirror-Go MIRROR items honored (TPRD §15 MIRROR list):

* ``BatchPublisher.add`` size-trigger flush uses fresh background context.
* ``BatchPublisher`` has no max-buffer-size cap.
* ``Publisher.max_payload`` stored, not enforced.
* ``Subscriber.unsubscribe`` named "unsubscribe" but ACTUALLY calls
  ``sub.drain()``.

[traces-to: TPRD-§6-Module-events-corenats]
"""

from __future__ import annotations

from motadata_py_sdk.events.corenats._batch_publisher import BatchPublisher
from motadata_py_sdk.events.corenats._config import CoreNatsConfig
from motadata_py_sdk.events.corenats._const import (
    ATTR_MESSAGING_DESTINATION,
    DEFAULT_FLUSH_TIMEOUT,
    DEFAULT_MAX_CONCURRENT_FLUSH,
    DEFAULT_REQUEST_TIMEOUT,
)
from motadata_py_sdk.events.corenats._factory import (
    new_batch_publisher,
    new_publisher,
    new_subscriber,
)
from motadata_py_sdk.events.corenats._publisher import (
    Publisher,
    PublishHandler,
    PublishMiddleware,
)
from motadata_py_sdk.events.corenats._subscriber import (
    SubscribeHandler,
    SubscribeMiddleware,
    Subscriber,
)

__all__ = [
    "ATTR_MESSAGING_DESTINATION",
    "DEFAULT_FLUSH_TIMEOUT",
    "DEFAULT_MAX_CONCURRENT_FLUSH",
    "DEFAULT_REQUEST_TIMEOUT",
    "BatchPublisher",
    "CoreNatsConfig",
    "PublishHandler",
    "PublishMiddleware",
    "Publisher",
    "SubscribeHandler",
    "SubscribeMiddleware",
    "Subscriber",
    "new_batch_publisher",
    "new_publisher",
    "new_subscriber",
]
