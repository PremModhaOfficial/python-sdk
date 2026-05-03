"""Error classifiers: ``is_retryable``, ``is_temporary``, ``_NEVER_RETRY``.

``_NEVER_RETRY`` is populated AT DEFINITION TIME (CONV-12 fix, D3 iter 3)
with both fail-fast wrapper sentinels (``ErrCircuitOpen``,
``ErrRateLimitExceeded``) — both are defined in this same package
(``events.utils._errors``), so no cross-module rebind is required. The
previous design forward-declared this as ``frozenset()`` and mutated it
from ``middleware/__init__.py`` at import time; that pattern was
import-order-fragile (a caller that imported ``events.utils.is_retryable``
BEFORE any middleware module loaded would see an empty set, defeating the
breaker) AND violated CLAUDE.md rule 6 ("No global mutable state").

[traces-to: TPRD-§4.6]
"""

from __future__ import annotations

from typing import Final

from motadata_py_sdk.events.utils._errors import (
    ConfigError,
    ErrCircuitOpen,
    ErrClosed,
    ErrConnectionClosed,
    ErrConnectionTimeout,
    ErrDuplicateMsg,
    ErrInvalidConfig,
    ErrInvalidSubject,
    ErrMissingConfig,
    ErrNoAck,
    ErrPermissionDenied,
    ErrPublishTimeout,
    ErrRateLimitExceeded,
    ErrReconnectFailed,
    ErrSerializationFailed,
    ErrShutdownInProgress,
    SerializationError,
)

# --------------------------------------------------------------------------
# _NEVER_RETRY: types whose inheritance chain reaches a retryable base
# (e.g. ErrPublishFailed) but whose semantics are explicitly fail-fast.
# Checked BEFORE the inheritance walk so isinstance(e, ErrPublishFailed)
# does NOT auto-promote them to retryable. Defeats the composition footgun
# where `Retry(CircuitBreaker(...))` would retry through an OPEN breaker.
#
# Populated AT DEFINITION TIME (CONV-12 fix, D3 iter 3): both fail-fast
# wrapper sentinels (ErrCircuitOpen, ErrRateLimitExceeded) are defined
# in `_errors.py` in this same package, so we can inline them into the
# frozenset. The previous design forward-declared this as `frozenset()`
# and mutated it from middleware/__init__.py at import time — that pattern
# was import-order-fragile and violated CLAUDE.md rule 6 (no global mutable
# state). The cross-module rebind is REMOVED.
# --------------------------------------------------------------------------

_NEVER_RETRY: Final[frozenset[type[BaseException]]] = frozenset(
    {
        ErrCircuitOpen,
        ErrRateLimitExceeded,
    }
)
"""Fail-fast wrapper types — never retry, even though they inherit from
``ErrPublishFailed`` (which would otherwise be retryable).

Populated at module-definition time (CONV-12 fix, D3 iter 3). Bound as a
``Final[frozenset[...]]`` so mypy + downstream readers get an immutable,
side-effect-free contract.
"""

# --- _NON_RETRYABLE_BASES — checked AFTER _NEVER_RETRY ---
#
# Defined as a tuple of (already-imported) classes for hot-path
# `isinstance(err, _NON_RETRYABLE_BASES)` — `isinstance` accepts a tuple as
# its second arg and short-circuits on the first match. Module-level tuple
# binding means zero per-call allocation.

_NON_RETRYABLE_BASES: Final[tuple[type[BaseException], ...]] = (
    ErrConnectionClosed,
    ErrDuplicateMsg,
    ErrInvalidSubject,
    ErrPermissionDenied,
    ErrInvalidConfig,
    ErrMissingConfig,
    ErrSerializationFailed,
    ErrShutdownInProgress,
    ErrClosed,
    SerializationError,
    ConfigError,
)
"""Tuple of the 9 non-retryable sentinels + 2 wrapper types whose
``is_retryable`` answer is False. Bound at module load so the hot path
allocates nothing."""


# --- _TEMPORARY_TYPES — for is_temporary; tuple for fast tuple-contains ---
#
# Per TPRD §4.6 table, only 4 sentinels are flagged Temporary=yes:
# ErrConnectionTimeout, ErrReconnectFailed, ErrPublishTimeout, ErrNoAck.

_TEMPORARY_TYPES: Final[tuple[type[BaseException], ...]] = (
    ErrConnectionTimeout,
    ErrReconnectFailed,
    ErrPublishTimeout,
    ErrNoAck,
)
"""The 4 sentinels for which ``is_temporary`` returns True."""


def is_retryable(err: BaseException) -> bool:
    """Whether this error should be retried by the Retry middleware.

    Returns False for:

      1. Any type listed in ``_NEVER_RETRY`` (currently ``ErrCircuitOpen``,
         ``ErrRateLimitExceeded``). Checked FIRST — these inherit from
         ``ErrPublishFailed`` but their semantics are fail-fast; retrying
         defeats the breaker / limiter.
      2. Any of the 9 non-retryable sentinels (``ErrConnectionClosed``,
         ``ErrDuplicateMsg``, ``ErrInvalidSubject``, ``ErrPermissionDenied``,
         ``ErrInvalidConfig``, ``ErrMissingConfig``,
         ``ErrSerializationFailed``, ``ErrShutdownInProgress``,
         ``ErrClosed``).
      3. Any ``SerializationError`` / ``ConfigError`` instance.

    Returns True otherwise (for retryable ``EventsError`` subtypes AND for
    ``ErrNoMessages`` — the empty-fetch case is transient; a Retry wrapper
    retrying after the next ack_wait window IS the right behavior).

    NOTE on inheritance: ``ErrCircuitOpen(ErrPublishFailed)`` and
    ``ErrRateLimitExceeded(ErrPublishFailed)`` MUST keep that inheritance
    so callers using ``isinstance(e, ErrPublishFailed)`` still match Go's
    error-tree behavior (verified by checks 116, 152). The behavioral fix
    is the explicit ``_NEVER_RETRY`` exclusion in this function — the type
    hierarchy is unchanged.

    Hot path: ``type(err) in _NEVER_RETRY`` (frozenset O(1) hash lookup;
    ~50ns C-impl) followed by ``isinstance`` check against the tuple of
    non-retryable bases (~150ns). Total floor ~200-300ns; budget 500ns.
    ZERO allocations — all checks operate on the cached frozenset +
    class-tuple bound at module load.

    Args:
        err: The exception to classify. Any ``BaseException`` accepted;
            the sentinel hierarchy (``EventsError`` subclasses) is what
            this function is calibrated for, but unknown exceptions
            return True (default-retry on the assumption the caller knew
            what they raised).

    Returns:
        ``True`` if the Retry middleware should retry; ``False`` to
        fail-fast.

    [traces-to: TPRD-§4.6-is-retryable]
    [constraint: p50 <= 500ns | bench/bench_is_retryable_typical]
    [constraint: allocs_per_op == 0 | bench/bench_is_retryable_typical]
    """
    # 1. Fail-fast types FIRST (frozenset O(1)) — checks the EXACT class,
    #    not subclass-via-isinstance, so legitimate ErrPublishFailed
    #    instances are NOT swept up.
    if type(err) in _NEVER_RETRY:
        return False
    # 2. Non-retryable sentinels + wrappers (isinstance-via-tuple).
    # NOTE: explicit if/return rather than `return not isinstance(...)` to
    # keep the 3-step structure (NEVER_RETRY → non-retryable → default)
    # readable + to match the design narrative in algorithms.md.
    if isinstance(err, _NON_RETRYABLE_BASES):  # noqa: SIM103
        return False
    # 3. Default: retryable.
    return True


def is_temporary(err: BaseException) -> bool:
    """Whether this error is temporary (per TPRD §4.6 Temporary column).

    Returns True only for the 4 sentinels marked Temporary=yes:

      * ``ErrConnectionTimeout``
      * ``ErrReconnectFailed``
      * ``ErrPublishTimeout``
      * ``ErrNoAck``

    Returns False otherwise.

    Args:
        err: The exception to classify.

    Returns:
        ``True`` if the error is transient and a backoff-then-retry is
        the right caller response; ``False`` otherwise.

    [traces-to: TPRD-§4.6-is-temporary]
    """
    return isinstance(err, _TEMPORARY_TYPES)


__all__ = [
    "is_retryable",
    "is_temporary",
]
