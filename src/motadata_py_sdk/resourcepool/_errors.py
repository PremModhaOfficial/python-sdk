"""Exception taxonomy for motadata_py_sdk.resourcepool.

Authored per the ``python-exception-patterns`` skill. The class hierarchy is
the contract caller-side ``except`` handlers target.

Inheritance tree::

    Exception
    └── PoolError
        ├── PoolClosedError
        ├── PoolEmptyError
        ├── ConfigError
        └── ResourceCreationError    (chains via PEP 3134 __cause__)

[traces-to: TPRD-5.4-PoolError]
"""

from __future__ import annotations


class PoolError(Exception):
    """Base class for every error raised by ``motadata_py_sdk.resourcepool``.

    Catch :class:`PoolError` to handle every pool-specific failure in one
    branch. Sub-classes are sentinel types — they carry no extra fields
    beyond the inherited ``args``. Callers test via ``isinstance`` rather
    than message-string-matching.

    [traces-to: TPRD-5.4-PoolError]
    """


class PoolClosedError(PoolError):
    """Raised on use of a pool whose :meth:`Pool.aclose` has been called.

    All public methods (``acquire``, ``acquire_resource``, ``try_acquire``,
    ``release``) check the ``_closed`` flag before doing work and raise this
    sentinel when set.

    [traces-to: TPRD-5.4-PoolClosedError]
    """


class PoolEmptyError(PoolError):
    """Raised by :meth:`Pool.try_acquire` when no slot is available.

    ``try_acquire`` is the only non-blocking acquire path. Its async
    counterparts (:meth:`Pool.acquire`, :meth:`Pool.acquire_resource`) park
    until a slot frees, so they never raise this exception.

    [traces-to: TPRD-5.4-PoolEmptyError]
    """


class ConfigError(PoolError):
    """Raised on invalid :class:`PoolConfig` or sync/async hook mismatch.

    Two distinct conditions fire this exception:

    1. :class:`Pool.__init__` detects ``max_size <= 0`` or
       ``on_create is None``.
    2. :meth:`Pool.try_acquire` is called against a pool whose ``on_create``
       hook is asynchronous (the sync API cannot await).

    Not retryable; the caller's config is wrong.

    [traces-to: TPRD-5.4-ConfigError]
    """


class ResourceCreationError(PoolError):
    """Raised by acquire methods when the user's ``on_create`` hook itself raised.

    The original exception is preserved as ``__cause__`` (PEP 3134). Callers
    drill into ``error.__cause__`` to inspect the underlying failure.

    The slot reservation is rolled back before this exception propagates, so
    a subsequent ``acquire`` will retry creation.

    Note: ``asyncio.CancelledError`` raised from ``on_create`` is NOT wrapped
    — it is re-raised verbatim per ``python-asyncio-leak-prevention`` Rule 1.

    [traces-to: TPRD-7-HOOK-FAILURE]
    """


__all__ = [
    "ConfigError",
    "PoolClosedError",
    "PoolEmptyError",
    "PoolError",
    "ResourceCreationError",
]
