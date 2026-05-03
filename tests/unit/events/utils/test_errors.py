"""Sentinel byte-exact string tests for ``events.utils._errors`` (TPRD §4.6).

Per SEMVER-8 WARN closure: this test MUST cover ALL 36 sentinels currently
exposed in ``events.utils._errors`` (NOT the stale 33 / 34 documented at
earlier design revisions). The parametrize table below is the canonical
list and MUST be the byte-exact mirror of TPRD §4.6 (rows 1-33) PLUS:

  * ``ErrNoMessages`` — added at D3 iter 1 per DD-3.
  * ``ErrCircuitOpen`` and ``ErrRateLimitExceeded`` — relocated here from
    ``events.middleware`` at D3 iter 3 per CONV-12 fix; their messages
    are ``"circuit breaker open"`` and ``"rate limit exceeded"``.

Cross-language requirement: every sentinel's ``str()`` MUST match the Go
SDK ``utils/errors.go`` ``.Error()`` byte-for-byte for the 33 original
sentinels. The 3 Python additions (``ErrNoMessages``,  ``ErrCircuitOpen``,
``ErrRateLimitExceeded``) have Python-defined messages.

Wrapper-type formatting (``Error``, ``TenantError``, ``SerializationError``,
``ConfigError``, ``ValidationError``, ``MultiError``) is exercised in
dedicated tests below.

[traces-to: TPRD-§4.6-Sentinel-Inventory]
[traces-to: TPRD-§14-check-27]
"""

from __future__ import annotations

import inspect
from typing import Any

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
    Error,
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
    MultiError,
    SerializationError,
    TenantError,
    ValidationError,
)
from motadata_py_sdk.events.utils import _errors as _errors_mod

# --------------------------------------------------------------------------
# Canonical 36-sentinel byte-exact string table.
#
# This list IS the SEMVER-8 closure — it MUST stay 36 long until either
# (a) a new sentinel is added (count→37 + design.interfaces.md update) or
# (b) one is removed (count→35 + major-version bump + interfaces.md update).
# --------------------------------------------------------------------------

SENTINEL_TABLE: list[tuple[type[EventsError], str]] = [
    # 25 retryable sentinels (TPRD §4.6 table)
    (ErrNotConnected, "not connected"),
    (ErrAlreadyConnected, "already connected"),
    (ErrConnectionTimeout, "connection timeout"),
    (ErrReconnectFailed, "reconnect failed"),
    (ErrPublishFailed, "publish failed"),
    (ErrPublishTimeout, "publish timeout"),
    (ErrNoAck, "no acknowledgment received"),
    (ErrStreamNotFound, "stream not found"),
    (ErrInvalidMessage, "invalid message"),
    (ErrMessageTooLarge, "message too large"),
    (ErrRequestTimeout, "request timeout"),
    (ErrNoReply, "no reply received"),
    (ErrSubscriptionClosed, "subscription closed"),
    (ErrSubscriptionInvalid, "subscription invalid"),
    (ErrMaxMessagesExceeded, "max messages exceeded"),
    (ErrAuthFailed, "authentication failed"),
    (ErrAuthExpired, "authentication expired"),
    (ErrInvalidCredentials, "invalid credentials"),
    (ErrTenantNotFound, "tenant not found"),
    (ErrTenantExists, "tenant already exists"),
    (ErrTenantDisconnected, "tenant disconnected"),
    (ErrDeserializationFailed, "deserialization failed"),
    (ErrJetStreamNotEnabled, "jetstream not enabled"),
    (ErrInvalidArgument, "invalid argument"),
    (ErrNoMessages, "no messages available"),  # D3 iter 1, DD-3
    # 9 non-retryable sentinels (TPRD §4.6 table)
    (ErrConnectionClosed, "connection closed"),
    (ErrDuplicateMsg, "duplicate message"),
    (ErrInvalidSubject, "invalid subject"),
    (ErrPermissionDenied, "permission denied"),
    (ErrInvalidConfig, "invalid configuration"),
    (ErrMissingConfig, "missing required configuration"),
    (ErrSerializationFailed, "serialization failed"),
    (ErrShutdownInProgress, "shutdown in progress"),
    (ErrClosed, "closed"),
    # 2 fail-fast wrapper sentinels (D3 iter 3, CONV-12)
    (ErrCircuitOpen, "circuit breaker open"),
    (ErrRateLimitExceeded, "rate limit exceeded"),
]


def test_sentinel_table_count_is_36() -> None:
    """SEMVER-8 closure: the events.utils sentinel inventory MUST be 36.

    33 (rev-2) -> 34 (D3 iter 1, +ErrNoMessages) ->
    36 (D3 iter 3, +ErrCircuitOpen + ErrRateLimitExceeded relocated from
    middleware per CONV-12).
    """
    assert len(SENTINEL_TABLE) == 36


def test_sentinel_classes_are_unique() -> None:
    """No accidental duplicate row in the parametrize table."""
    classes = [cls for cls, _ in SENTINEL_TABLE]
    assert len(set(classes)) == 36


@pytest.mark.parametrize(("exc_cls", "expected"), SENTINEL_TABLE)
def test_sentinel_str_byte_exact(exc_cls: type[EventsError], expected: str) -> None:
    """Each sentinel renders to its TPRD §4.6 byte-exact ``.args[0]`` string.

    Parametrized over all 36 sentinels — closes the SEMVER-8 WARN by giving
    impl + reviewers + future learning-engine patches a single canonical
    table to keep in lock-step with ``_errors.py``.

    [traces-to: TPRD-§14-check-27]
    """
    inst = exc_cls()
    assert str(inst) == expected
    # Defense-in-depth: .args[0] is the Python-level invariant.
    assert inst.args == (expected,)


@pytest.mark.parametrize(("exc_cls", "_msg"), SENTINEL_TABLE)
def test_every_sentinel_inherits_eventserror(
    exc_cls: type[EventsError],
    _msg: str,
) -> None:
    """Every sentinel ISA EventsError so a single ``except EventsError`` catches all."""
    assert issubclass(exc_cls, EventsError)
    assert issubclass(exc_cls, Exception)


def test_eventserror_is_a_real_base() -> None:
    """``EventsError`` is a usable except-target on its own."""
    with pytest.raises(EventsError):
        raise ErrNotConnected()


def test_module_inventory_matches_table() -> None:
    """The ``_errors`` module's set of EventsError-but-not-wrapper subclasses
    MUST equal the 36 in SENTINEL_TABLE — guards against a sentinel being
    added in source without updating this table (and vice versa).

    SEMVER-8 enforcement: drift between the source module and this table
    is the EXACT signal SEMVER-8 was opened to prevent.
    """
    wrappers = {
        "Error",
        "TenantError",
        "SerializationError",
        "ConfigError",
        "ValidationError",
        "MultiError",
        "EventsError",
    }
    found = {
        name
        for name in dir(_errors_mod)
        if not name.startswith("_")
        and inspect.isclass(getattr(_errors_mod, name))
        and issubclass(getattr(_errors_mod, name), EventsError)
        and name not in wrappers
    }
    expected = {cls.__name__ for cls, _ in SENTINEL_TABLE}
    assert found == expected, (
        f"Drift between source module ({len(found)}) and SENTINEL_TABLE ({len(expected)}). "
        f"In source not in table: {found - expected}. "
        f"In table not in source: {expected - found}."
    )


# --------------------------------------------------------------------------
# Inheritance assertions for the CONV-12 relocated sentinels.
#
# `ErrCircuitOpen` and `ErrRateLimitExceeded` MUST inherit from
# `ErrPublishFailed` so `isinstance(e, ErrPublishFailed)` returns True
# (mirror Go error tree; verified by checks 116, 152). The fail-fast
# behavior is enforced via `_NEVER_RETRY` — see test_is_retryable.py.
# --------------------------------------------------------------------------


def test_circuit_open_inherits_publish_failed() -> None:
    """ErrCircuitOpen ISA ErrPublishFailed (Go error tree mirror)."""
    inst = ErrCircuitOpen()
    assert isinstance(inst, ErrPublishFailed)
    assert isinstance(inst, EventsError)
    assert isinstance(inst, Exception)


def test_rate_limit_exceeded_inherits_publish_failed() -> None:
    """ErrRateLimitExceeded ISA ErrPublishFailed (Go error tree mirror)."""
    inst = ErrRateLimitExceeded()
    assert isinstance(inst, ErrPublishFailed)
    assert isinstance(inst, EventsError)


# --------------------------------------------------------------------------
# Wrapper-type formatting (TPRD §4.6 wrapping types)
# --------------------------------------------------------------------------


def test_error_wrapper_with_op() -> None:
    """``Error`` formats as '<kind>: <op>: <err>' when op is set."""
    e = Error(op="publish", kind="net", err=RuntimeError("eof"))
    assert str(e) == "net: publish: eof"


def test_error_wrapper_without_op() -> None:
    """``Error`` formats as '<kind>: <err>' when op is empty."""
    e = Error(kind="net", err=RuntimeError("eof"))
    assert str(e) == "net: eof"


def test_error_wrapper_sets_cause() -> None:
    """``Error`` chains the wrapped exception via ``__cause__`` for trace clarity."""
    inner = RuntimeError("eof")
    e = Error(kind="net", err=inner)
    assert e.__cause__ is inner


def test_error_wrapper_details_default() -> None:
    """``Error.details`` defaults to ``{}`` when not supplied."""
    e = Error(kind="net")
    assert e.details == {}


def test_tenant_error_with_op() -> None:
    """``TenantError`` formats as 'tenant <id>: <op>: <err>'."""
    e = TenantError(tenant_id="t1", op="publish", err=RuntimeError("denied"))
    assert str(e) == "tenant t1: publish: denied"


def test_tenant_error_without_op() -> None:
    """``TenantError`` formats as 'tenant <id>: <err>' when op is empty."""
    e = TenantError(tenant_id="t1", err=RuntimeError("denied"))
    assert str(e) == "tenant t1: denied"


def test_serialization_error_format() -> None:
    """``SerializationError`` formats as '<operation> <type>: <err>'."""
    e = SerializationError(operation="encode", type_="event", err=RuntimeError("bad"))
    assert str(e) == "encode event: bad"


def test_config_error_format() -> None:
    """``ConfigError`` formats as 'config error: <field>: <msg>'."""
    e = ConfigError(field="port", message="must be int")
    assert str(e) == "config error: port: must be int"


def test_validation_error_format() -> None:
    """``ValidationError`` formats as 'validation error: <field>: <msg>'."""
    e = ValidationError(field="tenant_id", message="bad chars", value="!!")
    assert str(e) == "validation error: tenant_id: bad chars"
    assert e.value == "!!"


def test_validation_error_value_default() -> None:
    """``ValidationError.value`` is ``None`` when not supplied."""
    e = ValidationError(field="x", message="y")
    assert e.value is None


def test_multierror_zero() -> None:
    """``MultiError([])`` formats as 'no errors'."""
    e = MultiError([])
    assert str(e) == "no errors"
    assert e.errors == []


def test_multierror_default_constructor_zero() -> None:
    """``MultiError()`` (no args) is the zero case."""
    e = MultiError()
    assert str(e) == "no errors"


def test_multierror_one_passthrough() -> None:
    """``MultiError([e])`` formats as ``str(e)`` verbatim."""
    inner = ErrNotConnected()
    e = MultiError([inner])
    assert str(e) == "not connected"
    assert e.errors == [inner]
    # __cause__ unwraps to the first error so isinstance(e, sentinel) walks
    # the chain (Python equivalent of Go's errors.Is).
    assert e.__cause__ is inner


def test_multierror_multiple_format() -> None:
    """``MultiError([a, b])`` formats as '2 errors occurred: <repr>'."""
    inner1 = ErrNotConnected()
    inner2 = ErrPublishTimeout()
    e = MultiError([inner1, inner2])
    rendered = str(e)
    assert rendered.startswith("2 errors occurred:")
    assert "not connected" in rendered
    assert "publish timeout" in rendered


def test_multierror_first_is_cause() -> None:
    """``MultiError.__cause__`` is the FIRST collected error so
    ``isinstance(multi, sentinel)``-style walks resolve to the most-significant
    failure (Python equivalent of Go's ``Unwrap`` returning errs[0])."""
    inner1 = ErrNotConnected()
    inner2 = ErrPublishTimeout()
    e = MultiError([inner1, inner2])
    assert e.__cause__ is inner1


# --------------------------------------------------------------------------
# Pickle / repr ergonomics — sentinels created via _make_sentinel must
# survive isinstance() and basic repr without surprises.
# --------------------------------------------------------------------------


@pytest.mark.parametrize(("exc_cls", "_msg"), SENTINEL_TABLE)
def test_sentinel_module_is_errors_module(
    exc_cls: type[EventsError],
    _msg: str,
) -> None:
    """Each sentinel's ``__module__`` is the events.utils._errors module
    so trace-back rendering shows a stable home location."""
    assert exc_cls.__module__ == "motadata_py_sdk.events.utils._errors"


def test_sentinel_zero_arg_construction() -> None:
    """Each sentinel is zero-arg constructible (no required keyword args)."""
    failures: list[tuple[str, Any]] = []
    for cls, _ in SENTINEL_TABLE:
        try:
            cls()
        except Exception as exc:
            failures.append((cls.__name__, exc))
    assert not failures, f"Construction failures: {failures}"
