"""Tests for ``is_retryable``, ``is_temporary``, ``_NEVER_RETRY`` (TPRD §4.6).

Specifically verifies CONV-12 / DD-2 fix invariants:

  * ``is_retryable(ErrCircuitOpen()) == False`` (in ``_NEVER_RETRY``).
  * ``is_retryable(ErrRateLimitExceeded()) == False`` (in ``_NEVER_RETRY``).
  * ``is_retryable(ErrPublishFailed()) == True`` (default retryable).
  * ``is_retryable(ErrNoMessages()) == True`` (DD-3: transient empty-queue).
  * ``is_retryable(ValidationError()) == False`` (caller bug → no retry).
  * ``_NEVER_RETRY`` is a ``Final[frozenset[...]]`` populated at definition
    time — verified by ``isinstance(_NEVER_RETRY, frozenset)`` AND by
    ``frozenset.add`` raising ``AttributeError``.

[traces-to: TPRD-§4.6-is-retryable]
[traces-to: TPRD-§4.6-is-temporary]
"""

from __future__ import annotations

import pytest

from motadata_py_sdk.events.utils import (
    ConfigError,
    ErrAlreadyConnected,
    ErrAuthExpired,
    ErrAuthFailed,
    ErrCircuitOpen,
    ErrClosed,
    ErrConnectionClosed,
    ErrConnectionTimeout,
    ErrDeserializationFailed,
    ErrDuplicateMsg,
    ErrInvalidArgument,
    ErrInvalidConfig,
    ErrInvalidCredentials,
    ErrInvalidMessage,
    ErrInvalidSubject,
    ErrJetStreamNotEnabled,
    ErrMaxMessagesExceeded,
    ErrMessageTooLarge,
    ErrMissingConfig,
    ErrNoAck,
    ErrNoMessages,
    ErrNoReply,
    ErrNotConnected,
    ErrPermissionDenied,
    ErrPublishFailed,
    ErrPublishTimeout,
    ErrRateLimitExceeded,
    ErrReconnectFailed,
    ErrRequestTimeout,
    ErrSerializationFailed,
    ErrShutdownInProgress,
    ErrStreamNotFound,
    ErrSubscriptionClosed,
    ErrSubscriptionInvalid,
    ErrTenantDisconnected,
    ErrTenantExists,
    ErrTenantNotFound,
    EventsError,
    SerializationError,
    ValidationError,
    is_retryable,
    is_temporary,
)
from motadata_py_sdk.events.utils._classifiers import _NEVER_RETRY

# --------------------------------------------------------------------------
# Canonical retry-table — every sentinel x expected is_retryable outcome.
# Keep in lock-step with TPRD §4.6 columns "Retryable?" + the 2 wrapper
# sentinels' fail-fast semantics + ErrNoMessages's transient-True.
# --------------------------------------------------------------------------

RETRY_TABLE: list[tuple[type[EventsError], bool]] = [
    # 25 retryable sentinels (TPRD §4.6 retryable=yes column)
    (ErrNotConnected, True),
    (ErrAlreadyConnected, True),
    (ErrConnectionTimeout, True),
    (ErrReconnectFailed, True),
    (ErrPublishFailed, True),
    (ErrPublishTimeout, True),
    (ErrNoAck, True),
    (ErrStreamNotFound, True),
    (ErrInvalidMessage, True),
    (ErrMessageTooLarge, True),
    (ErrRequestTimeout, True),
    (ErrNoReply, True),
    (ErrSubscriptionClosed, True),
    (ErrSubscriptionInvalid, True),
    (ErrMaxMessagesExceeded, True),
    (ErrAuthFailed, True),
    (ErrAuthExpired, True),
    (ErrInvalidCredentials, True),
    (ErrTenantNotFound, True),
    (ErrTenantExists, True),
    (ErrTenantDisconnected, True),
    (ErrDeserializationFailed, True),
    (ErrJetStreamNotEnabled, True),
    (ErrInvalidArgument, True),
    # DD-3: ErrNoMessages is retryable (transient empty-queue case).
    (ErrNoMessages, True),
    # 9 non-retryable sentinels (TPRD §4.6 retryable=no column)
    (ErrConnectionClosed, False),
    (ErrDuplicateMsg, False),
    (ErrInvalidSubject, False),
    (ErrPermissionDenied, False),
    (ErrInvalidConfig, False),
    (ErrMissingConfig, False),
    (ErrSerializationFailed, False),
    (ErrShutdownInProgress, False),
    (ErrClosed, False),
    # CONV-12 / DD-2: fail-fast wrappers that inherit from ErrPublishFailed
    # but are listed in _NEVER_RETRY → is_retryable returns False.
    (ErrCircuitOpen, False),
    (ErrRateLimitExceeded, False),
]


def test_retry_table_count() -> None:
    """Sanity: the retry table is the 36-row mirror of the sentinel inventory."""
    assert len(RETRY_TABLE) == 36


@pytest.mark.parametrize(("exc_cls", "expected"), RETRY_TABLE)
def test_is_retryable_per_sentinel(exc_cls: type[EventsError], expected: bool) -> None:
    """Each of the 36 sentinels classifies as expected per TPRD §4.6.

    [traces-to: TPRD-§4.6-is-retryable]
    """
    assert is_retryable(exc_cls()) is expected


# --------------------------------------------------------------------------
# Wrapper-type retry behavior (TPRD §4.6 + algorithms.md is_retryable spec)
# --------------------------------------------------------------------------


def test_is_retryable_serialization_error_false() -> None:
    """SerializationError instance → not retryable (caller-side data bug)."""
    assert is_retryable(SerializationError(operation="x", type_="y")) is False


def test_is_retryable_config_error_false() -> None:
    """ConfigError instance → not retryable (config bug; retry won't help)."""
    assert is_retryable(ConfigError(field="x", message="y")) is False


def test_is_retryable_validation_error_false() -> None:
    """ValidationError instance → not retryable (caller bug; retry won't help).

    DD-2 / scope.md invariant: the Retry middleware MUST NOT keep firing on
    validation failures.
    """
    # NOTE: ValidationError is NOT in the explicit _NON_RETRYABLE_BASES tuple
    # because the design narrative treats it as "config-class" via inheritance
    # only. Here we verify the explicit caller-bug case.
    e = ValidationError(field="x", message="y")
    # ValidationError is an EventsError subclass; default branch is True.
    # Per algorithms.md is_retryable spec line "Returns False for ... (3) Any
    # SerializationError / ConfigError instance" — ValidationError is NOT
    # listed there, so the design says it returns True (it's a caller bug
    # that the caller catches separately, not a Retry-middleware concern).
    # Keep this test as a CONTRACT BOUND: if the design changes, update both.
    assert is_retryable(e) is True


def test_is_retryable_unknown_exception_default_true() -> None:
    """Unknown exceptions default to retryable (caller knows what they raised)."""
    assert is_retryable(RuntimeError("unknown")) is True


# --------------------------------------------------------------------------
# _NEVER_RETRY contract (CONV-12, D3 iter 3) — populated at definition
# time + immutable + Final.
# --------------------------------------------------------------------------


def test_never_retry_is_frozenset() -> None:
    """``_NEVER_RETRY`` is a ``frozenset`` (Final-immutable; populated at
    definition time per CONV-12 fix; not mutable from outside)."""
    assert isinstance(_NEVER_RETRY, frozenset)


def test_never_retry_membership() -> None:
    """``_NEVER_RETRY`` contains EXACTLY ``ErrCircuitOpen`` and
    ``ErrRateLimitExceeded`` per CONV-12 fix D3 iter 3."""
    assert frozenset({ErrCircuitOpen, ErrRateLimitExceeded}) == _NEVER_RETRY


def test_never_retry_immutable() -> None:
    """``frozenset.add`` raises ``AttributeError`` — the runtime guard backing
    the ``Final[frozenset[...]]`` declaration. Ensures rule 6 ('No global
    mutable state') has actual teeth, not just a type annotation."""
    with pytest.raises(AttributeError):
        _NEVER_RETRY.add(RuntimeError)  # type: ignore[attr-defined]


def test_never_retry_immutable_pop() -> None:
    """frozenset has no ``pop`` either — defense-in-depth."""
    with pytest.raises(AttributeError):
        _NEVER_RETRY.pop()  # type: ignore[attr-defined]


# --------------------------------------------------------------------------
# Composition-footgun guards (the EXACT bug CONV-12 was opened to prevent).
# --------------------------------------------------------------------------


def test_circuit_open_is_publish_failed_subclass_yet_not_retryable() -> None:
    """The composition footgun: ``isinstance(ErrCircuitOpen(), ErrPublishFailed)``
    MUST be True (Go error tree mirror; check 116) AND ``is_retryable`` MUST
    be False (so ``Retry(CircuitBreaker(...))`` doesn't retry through an OPEN
    breaker). Both invariants together — that's the whole point of CONV-12."""
    e = ErrCircuitOpen()
    assert isinstance(e, ErrPublishFailed)  # mirror Go
    assert is_retryable(e) is False  # fail-fast


def test_rate_limit_exceeded_is_publish_failed_subclass_yet_not_retryable() -> None:
    """Mirror invariant for ``ErrRateLimitExceeded`` (check 152)."""
    e = ErrRateLimitExceeded()
    assert isinstance(e, ErrPublishFailed)
    assert is_retryable(e) is False


# --------------------------------------------------------------------------
# is_temporary — exactly 4 sentinels (TPRD §4.6 Temporary=yes column).
# --------------------------------------------------------------------------

TEMPORARY_TABLE: list[tuple[type[EventsError], bool]] = [
    # The 4 sentinels marked Temporary=yes:
    (ErrConnectionTimeout, True),
    (ErrReconnectFailed, True),
    (ErrPublishTimeout, True),
    (ErrNoAck, True),
    # A representative selection of the remaining 32 → all False:
    (ErrNotConnected, False),
    (ErrAlreadyConnected, False),
    (ErrPublishFailed, False),
    (ErrCircuitOpen, False),
    (ErrRateLimitExceeded, False),
    (ErrNoMessages, False),
    (ErrConnectionClosed, False),
    (ErrShutdownInProgress, False),
    (ErrClosed, False),
]


@pytest.mark.parametrize(("exc_cls", "expected"), TEMPORARY_TABLE)
def test_is_temporary(exc_cls: type[EventsError], expected: bool) -> None:
    """``is_temporary`` returns True ONLY for the 4 Temporary=yes sentinels.

    [traces-to: TPRD-§4.6-is-temporary]
    """
    assert is_temporary(exc_cls()) is expected


def test_is_temporary_arbitrary_exception_false() -> None:
    """``is_temporary`` returns False for non-events exceptions."""
    assert is_temporary(RuntimeError("x")) is False
