"""Sentinel exception hierarchy for the resourcepool package.

Every error raised by Pool descends from PoolError. PoolError descends from
Exception (NOT BaseException), so caller `except Exception:` clauses catch
pool errors but the system-level BaseException family (CancelledError,
KeyboardInterrupt, SystemExit) is left alone.

[traces-to: TPRD-§5.4-PoolError]
[stable-since: v1.0.0]
"""

from __future__ import annotations


class PoolError(Exception):
    """PoolError is the base sentinel for all resourcepool errors.

    Catch this when you want to handle any pool problem generically::

        try:
            await pool.acquire_resource()
        except PoolError as e:
            log.error("pool issue: %s", e)

    Subclasses:
        - :class:`PoolClosedError` — operation against a closed pool.
        - :class:`PoolEmptyError` — ``try_acquire`` saw no idle slot and no capacity.
        - :class:`ConfigError` — invalid PoolConfig or sync/async hook mismatch.
        - :class:`ResourceCreationError` — ``on_create`` raised; user error in ``__cause__``.

    Example:
        >>> try:
        ...     raise PoolError("example")
        ... except Exception as e:
        ...     isinstance(e, PoolError)
        True

    [traces-to: TPRD-§5.4-PoolError]
    [stable-since: v1.0.0]
    """


class PoolClosedError(PoolError):
    """PoolClosedError is raised on any operation against a closed pool.

    Example:
        >>> err = PoolClosedError("pool 'p' is closed")
        >>> isinstance(err, PoolError)
        True

    [traces-to: TPRD-§5.4-PoolClosedError]
    [stable-since: v1.0.0]
    """


class PoolEmptyError(PoolError):
    """PoolEmptyError is raised by ``try_acquire`` when no slot is immediately available.

    Distinguishes "currently exhausted" from "permanently broken." Caller may
    fall back to the async path::

        try:
            r = pool.try_acquire()
        except PoolEmptyError:
            r = await pool.acquire_resource(timeout=1.0)

    Example:
        >>> err = PoolEmptyError("pool 'p' has no idle slot and is at capacity")
        >>> isinstance(err, PoolError)
        True

    [traces-to: TPRD-§5.4-PoolEmptyError]
    [stable-since: v1.0.0]
    """


class ConfigError(PoolError):
    """ConfigError is raised on invalid PoolConfig or a sync/async hook mismatch.

    Specific cases:
        - ``max_size <= 0``
        - ``on_create is None``
        - ``try_acquire`` called when ``on_create`` is async (cannot be awaited from sync)

    Example:
        >>> err = ConfigError("max_size must be > 0")
        >>> isinstance(err, PoolError)
        True

    [traces-to: TPRD-§5.4-ConfigError]
    [stable-since: v1.0.0]
    """


class ResourceCreationError(PoolError):
    """ResourceCreationError wraps a user exception raised by ``on_create``.

    The original user exception is preserved on ``__cause__`` (raised via
    ``raise ResourceCreationError(...) from user_exc``).

    Example:
        >>> user = ValueError("bad")
        >>> try:
        ...     raise ResourceCreationError("on_create failed in pool 'p'") from user
        ... except ResourceCreationError as e:
        ...     e.__cause__ is user
        True

    [traces-to: TPRD-§7-ResourceCreationError]
    [stable-since: v1.0.0]
    """
