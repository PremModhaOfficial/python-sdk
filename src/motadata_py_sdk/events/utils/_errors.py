"""Events sentinel exception hierarchy with byte-exact ``.args[0]`` strings.

Every sentinel's ``str()`` MUST match TPRD §4.6 byte-for-byte. These strings
cross language boundaries (cross-checked against Go SDK error strings in
``motadatagosdk/utils/errors.go``).

The ``Err<Name>`` naming (rather than ruff-N818's preferred ``<Name>Error``)
mirrors the Go SDK sentinel naming exactly — the wire-contract requires the
Python error class name be discoverable from the Go-side string and vice
versa. Ruff's N818 is suppressed for this module.

**Sentinel count history (SEMVER-8 fix, D3 iter 3)**:

  * **rev-2**: 33 sentinels.
  * **D3 iter 1**: 33 -> **34** (+ ``ErrNoMessages`` per DD-3 — raised by
    ``Consumer.next`` on empty fetch; transient empty-queue case;
    ``is_retryable`` returns True; NOT in ``_NEVER_RETRY``).
  * **D3 iter 3**: 34 -> **36** (+ ``ErrCircuitOpen`` and
    ``ErrRateLimitExceeded`` RELOCATED here from ``events.middleware`` per
    CONV-12 fix so ``_NEVER_RETRY`` can be populated at definition time
    without import-order fragility — the previous design forward-declared
    ``_NEVER_RETRY = frozenset()`` and mutated it from
    ``middleware/__init__.py``; that pattern violated CLAUDE.md rule 6 and
    was import-order-fragile).

[traces-to: TPRD-§4.6-Sentinel-Inventory]
"""
from __future__ import annotations

from typing import Any

# --- Root of the events sentinel hierarchy ---


class EventsError(Exception):
    """Root of the events sentinel hierarchy.

    Every sentinel below sets ``__str__`` to a byte-exact string per
    TPRD §4.6. The root is itself a usable ``except`` target — a single
    ``except EventsError`` catches every sentinel + wrapper in this module.

    [traces-to: TPRD-§4.6]
    """


# --------------------------------------------------------------------------
# 25 retryable sentinels (str() values byte-exact per TPRD §4.6 table)
# --------------------------------------------------------------------------


def _make_sentinel(name: str, message: str, base: type[EventsError]) -> type[EventsError]:
    """Internal: synthesize a zero-arg sentinel class with byte-exact ``str()``.

    Used only at module-load time to keep the 36 sentinel definitions DRY
    without sacrificing pickle / isinstance ergonomics.
    """
    cls = type(
        name,
        (base,),
        {
            "_MESSAGE": message,
            "__init__": lambda self: base.__init__(self, message),
            "__doc__": (
                f"{name} sentinel.\n\n"
                f"    str() == {message!r}\n\n"
                f"    [traces-to: TPRD-§4.6-{name}]"
            ),
            "__module__": __name__,
        },
    )
    return cls


# 25 retryable sentinels (TPRD §4.6 table)
ErrNotConnected = _make_sentinel("ErrNotConnected", "not connected", EventsError)
ErrAlreadyConnected = _make_sentinel("ErrAlreadyConnected", "already connected", EventsError)
ErrConnectionTimeout = _make_sentinel("ErrConnectionTimeout", "connection timeout", EventsError)
ErrReconnectFailed = _make_sentinel("ErrReconnectFailed", "reconnect failed", EventsError)
ErrPublishFailed = _make_sentinel("ErrPublishFailed", "publish failed", EventsError)
ErrPublishTimeout = _make_sentinel("ErrPublishTimeout", "publish timeout", EventsError)
ErrNoAck = _make_sentinel("ErrNoAck", "no acknowledgment received", EventsError)
ErrStreamNotFound = _make_sentinel("ErrStreamNotFound", "stream not found", EventsError)
ErrInvalidMessage = _make_sentinel("ErrInvalidMessage", "invalid message", EventsError)
ErrMessageTooLarge = _make_sentinel("ErrMessageTooLarge", "message too large", EventsError)
ErrRequestTimeout = _make_sentinel("ErrRequestTimeout", "request timeout", EventsError)
ErrNoReply = _make_sentinel("ErrNoReply", "no reply received", EventsError)
ErrSubscriptionClosed = _make_sentinel("ErrSubscriptionClosed", "subscription closed", EventsError)
ErrSubscriptionInvalid = _make_sentinel(
    "ErrSubscriptionInvalid", "subscription invalid", EventsError
)
ErrMaxMessagesExceeded = _make_sentinel(
    "ErrMaxMessagesExceeded", "max messages exceeded", EventsError
)
ErrAuthFailed = _make_sentinel("ErrAuthFailed", "authentication failed", EventsError)
ErrAuthExpired = _make_sentinel("ErrAuthExpired", "authentication expired", EventsError)
ErrInvalidCredentials = _make_sentinel("ErrInvalidCredentials", "invalid credentials", EventsError)
ErrTenantNotFound = _make_sentinel("ErrTenantNotFound", "tenant not found", EventsError)
ErrTenantExists = _make_sentinel("ErrTenantExists", "tenant already exists", EventsError)
ErrTenantDisconnected = _make_sentinel("ErrTenantDisconnected", "tenant disconnected", EventsError)
ErrDeserializationFailed = _make_sentinel(
    "ErrDeserializationFailed", "deserialization failed", EventsError
)
ErrJetStreamNotEnabled = _make_sentinel(
    "ErrJetStreamNotEnabled", "jetstream not enabled", EventsError
)
ErrInvalidArgument = _make_sentinel("ErrInvalidArgument", "invalid argument", EventsError)

# DD-3 fix (D3 iter 1): NEW sentinel — raised by Consumer.next on empty fetch.
# Python-idiomatic translation of Go's plain-string `errors.New("no messages
# available")`. Default is_retryable behavior is True (transient empty-queue
# case; retry after the next ack_wait IS the right behavior). NOT in
# _NEVER_RETRY.
ErrNoMessages = _make_sentinel("ErrNoMessages", "no messages available", EventsError)

# --------------------------------------------------------------------------
# 9 NON-retryable sentinels (returned False by is_retryable)
# --------------------------------------------------------------------------

ErrConnectionClosed = _make_sentinel("ErrConnectionClosed", "connection closed", EventsError)
ErrDuplicateMsg = _make_sentinel("ErrDuplicateMsg", "duplicate message", EventsError)
ErrInvalidSubject = _make_sentinel("ErrInvalidSubject", "invalid subject", EventsError)
ErrPermissionDenied = _make_sentinel("ErrPermissionDenied", "permission denied", EventsError)
ErrInvalidConfig = _make_sentinel("ErrInvalidConfig", "invalid configuration", EventsError)
ErrMissingConfig = _make_sentinel(
    "ErrMissingConfig", "missing required configuration", EventsError
)
ErrSerializationFailed = _make_sentinel(
    "ErrSerializationFailed", "serialization failed", EventsError
)
ErrShutdownInProgress = _make_sentinel("ErrShutdownInProgress", "shutdown in progress", EventsError)
ErrClosed = _make_sentinel("ErrClosed", "closed", EventsError)


# --------------------------------------------------------------------------
# Wrapping types (rich-data wrappers; NOT zero-arg sentinels)
# --------------------------------------------------------------------------


class Error(EventsError):
    """Generic ``{op, kind, err, details}`` wrapper.

    str() format: ``'<kind>: <op>: <err>'`` or ``'<kind>: <err>'`` if no op.

    [traces-to: TPRD-§4.6-Error]
    """

    op: str
    kind: str
    err: BaseException | None
    details: dict[str, Any]

    def __init__(
        self,
        *,
        op: str = "",
        kind: str = "",
        err: BaseException | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        self.op = op
        self.kind = kind
        self.err = err
        self.details = details if details is not None else {}
        msg = self._format()
        super().__init__(msg)
        if err is not None:
            self.__cause__ = err

    def _format(self) -> str:
        err_str = "" if self.err is None else str(self.err)
        if self.op:
            return f"{self.kind}: {self.op}: {err_str}"
        return f"{self.kind}: {err_str}"


class TenantError(EventsError):
    """``{tenant_id, op, err}`` wrapper.

    str() == ``'tenant <id>: <op>: <err>'`` or ``'tenant <id>: <err>'`` if no op.

    [traces-to: TPRD-§4.6-TenantError]
    """

    tenant_id: str
    op: str
    err: BaseException | None

    def __init__(
        self,
        *,
        tenant_id: str = "",
        op: str = "",
        err: BaseException | None = None,
    ) -> None:
        self.tenant_id = tenant_id
        self.op = op
        self.err = err
        err_str = "" if err is None else str(err)
        msg = f"tenant {tenant_id}: {op}: {err_str}" if op else f"tenant {tenant_id}: {err_str}"
        super().__init__(msg)
        if err is not None:
            self.__cause__ = err


class SerializationError(EventsError):
    """``{operation, type, err}`` wrapper.

    str() == ``'<operation> <type>: <err>'``. ``is_retryable`` returns False
    on instances.

    [traces-to: TPRD-§4.6-SerializationError]
    """

    operation: str
    type_: str
    err: BaseException | None

    def __init__(
        self,
        *,
        operation: str = "",
        type_: str = "",
        err: BaseException | None = None,
    ) -> None:
        self.operation = operation
        self.type_ = type_
        self.err = err
        err_str = "" if err is None else str(err)
        super().__init__(f"{operation} {type_}: {err_str}")
        if err is not None:
            self.__cause__ = err


class ConfigError(EventsError):
    """``{field, message}`` wrapper.

    str() == ``'config error: <field>: <msg>'``. ``is_retryable`` returns
    False on instances.

    [traces-to: TPRD-§4.6-ConfigError]
    """

    field: str
    message: str

    def __init__(self, *, field: str = "", message: str = "") -> None:
        self.field = field
        self.message = message
        super().__init__(f"config error: {field}: {message}")


class ValidationError(EventsError):
    """``{field, message, value}`` wrapper.

    str() == ``'validation error: <field>: <msg>'``. Used by every
    ``__post_init__`` validator in events-domain dataclasses (CONV-5 fix).

    [traces-to: TPRD-§4.6-ValidationError]
    """

    field: str
    message: str
    value: Any

    def __init__(self, *, field: str = "", message: str = "", value: Any = None) -> None:
        self.field = field
        self.message = message
        self.value = value
        super().__init__(f"validation error: {field}: {message}")


class MultiError(EventsError):
    """N-error aggregate. Constructor takes ``Iterable[BaseException]``.

    str() format:

      * n==0 -> ``'no errors'``
      * n==1 -> ``str(errs[0])`` verbatim
      * n>1  -> ``'<n> errors occurred: <slice repr>'``

    ``__cause__`` is set to the FIRST collected error so
    ``isinstance(multi, sentinel)`` matches the most significant failure
    (Python equivalent of Go's ``errors.Is(multi, sentinel)`` walking the
    Unwrap chain).

    [traces-to: TPRD-§4.6-MultiError]
    """

    errors: list[BaseException]

    def __init__(self, errors: list[BaseException] | None = None) -> None:
        self.errors = list(errors) if errors is not None else []
        n = len(self.errors)
        if n == 0:
            msg = "no errors"
        elif n == 1:
            msg = str(self.errors[0])
        else:
            msg = f"{n} errors occurred: {[str(e) for e in self.errors]!r}"
        super().__init__(msg)
        if n >= 1:
            # __cause__ for unwrap-chain compatibility with Go's
            # `errors.Is(multi, sentinel)` semantics.
            self.__cause__ = self.errors[0]


# --------------------------------------------------------------------------
# Fail-fast wrapper sentinels (CONV-12 fix, D3 iter 3 — relocated from
# events.middleware so _NEVER_RETRY can be populated at definition time)
# --------------------------------------------------------------------------
#
# Why these live here (NOT events.middleware):
#
# Original design (rev-1 through D3 iter 2) defined these in
# events.middleware and mutated `_NEVER_RETRY` from middleware/__init__.py
# at import time. That pattern was import-order-fragile (CONV-12, D3 iter 3):
# if a caller imported `events.utils.is_retryable` BEFORE any middleware
# module loaded, `_NEVER_RETRY` stayed empty and CB exceptions classified as
# retryable, defeating the breaker. It also violated CLAUDE.md rule 6 ("No
# global mutable state") via cross-module rebind.
#
# Resolution: move the two class definitions HERE (events.utils._errors), so
# `_NEVER_RETRY` (defined in `_classifiers.py`) can be populated at
# definition time from a single module. `events.middleware._circuit_breaker`
# and `_rate_limit` IMPORT these sentinels (not own them); raising them in
# middleware code is unchanged. The `_register_never_retry()` callback /
# module-init mutation pattern is REMOVED.
#
# Inheritance from `ErrPublishFailed` is preserved so
# `isinstance(e, ErrPublishFailed)` still matches (mirror Go error tree;
# verified by checks 116, 152). The `_NEVER_RETRY` exclusion in
# `is_retryable()` keeps Retry middleware from retrying these despite the
# inheritance.


class ErrCircuitOpen(ErrPublishFailed):  # type: ignore[misc, valid-type]
    """Raised by the circuit breaker when the breaker is OPEN.

    Inherits from ``ErrPublishFailed`` so ``isinstance(e, ErrPublishFailed)``
    still matches (mirrors Go error tree; verified by check 116). However,
    this type is listed in ``events.utils._classifiers._NEVER_RETRY`` so the
    Retry middleware does NOT retry it — composing
    ``Retry(CircuitBreaker(...))`` preserves the fail-fast semantics of the
    open breaker. See the ``is_retryable()`` docstring for the
    exclusion-list rationale.

    Lives in events.utils (NOT events.middleware) so ``_NEVER_RETRY`` can
    be populated at definition time without import-order fragility
    (CONV-12 fix, D3 iter 3). ``events.middleware._circuit_breaker``
    IMPORTS this sentinel.

    str() == ``'circuit breaker open'``

    [traces-to: TPRD-§9.2-ErrCircuitOpen]
    """

    _MESSAGE = "circuit breaker open"

    def __init__(self) -> None:
        # Bypass ErrPublishFailed's auto-arg lambda so we control the message.
        EventsError.__init__(self, self._MESSAGE)


class ErrRateLimitExceeded(ErrPublishFailed):  # type: ignore[misc, valid-type]
    """Raised by the rate limiter when the limit is exhausted.

    Inherits from ``ErrPublishFailed`` so ``isinstance(e, ErrPublishFailed)``
    still matches (mirrors Go error tree; verified by check 152). However,
    this type is listed in ``events.utils._classifiers._NEVER_RETRY`` so the
    Retry middleware does NOT retry it — composing
    ``Retry(RateLimit(...))`` preserves the fail-fast semantics of an
    exhausted limiter.

    Lives in events.utils (NOT events.middleware) so ``_NEVER_RETRY`` can
    be populated at definition time without import-order fragility
    (CONV-12 fix, D3 iter 3). ``events.middleware._rate_limit`` IMPORTS
    this sentinel.

    str() == ``'rate limit exceeded'``

    [traces-to: TPRD-§9.4-ErrRateLimitExceeded]
    """

    _MESSAGE = "rate limit exceeded"

    def __init__(self) -> None:
        EventsError.__init__(self, self._MESSAGE)


# --------------------------------------------------------------------------
# Module __all__
# --------------------------------------------------------------------------

__all__ = [
    # Wrappers
    "ConfigError",
    # 25 retryable sentinels
    "ErrAlreadyConnected",
    "ErrAuthExpired",
    "ErrAuthFailed",
    # Fail-fast wrapper sentinels (CONV-12 fix)
    "ErrCircuitOpen",
    # 9 non-retryable sentinels
    "ErrClosed",
    "ErrConnectionClosed",
    "ErrConnectionTimeout",
    "ErrDeserializationFailed",
    "ErrDuplicateMsg",
    "ErrInvalidArgument",
    "ErrInvalidConfig",
    "ErrInvalidCredentials",
    "ErrInvalidMessage",
    "ErrInvalidSubject",
    "ErrJetStreamNotEnabled",
    "ErrMaxMessagesExceeded",
    "ErrMessageTooLarge",
    "ErrMissingConfig",
    "ErrNoAck",
    "ErrNoMessages",
    "ErrNoReply",
    "ErrNotConnected",
    "ErrPermissionDenied",
    "ErrPublishFailed",
    "ErrPublishTimeout",
    "ErrRateLimitExceeded",
    "ErrReconnectFailed",
    "ErrRequestTimeout",
    "ErrSerializationFailed",
    "ErrShutdownInProgress",
    "ErrStreamNotFound",
    "ErrSubscriptionClosed",
    "ErrSubscriptionInvalid",
    "ErrTenantDisconnected",
    "ErrTenantExists",
    "ErrTenantNotFound",
    "Error",
    # Root
    "EventsError",
    "MultiError",
    "SerializationError",
    "TenantError",
    "ValidationError",
]
