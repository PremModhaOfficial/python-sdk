"""``CoreNatsConfig`` — frozen+slots dataclass for events.corenats construction.

Carries the knobs the three corenats clients (``Publisher``, ``BatchPublisher``,
``Subscriber``) need at construction time. ``__post_init__`` validates per
CONV-5 (D3 iter 3) + TPRD §15.31 (`python-class-design` skill rule):
fail-fast at construction with :class:`ValidationError` rather than at first
I/O. Mirror Go's `Config struct + New(cfg)` shape.

The Config does NOT own the ``nats.aio.client.Client`` — caller-owned per
TPRD §2 invariant 1 (and scope.md "Connection lifecycle"). The factory
functions in :mod:`motadata_py_sdk.events.corenats._factory` accept the
Config + the caller's ``nc`` and return the appropriate client.

Frozen+slots: per CONV-2 fix (H5-rev-3 D3 iter 2) — every Config in events
is immutable + slotted to reject post-construction mutation and remove the
per-instance ``__dict__`` memory tax.

[traces-to: TPRD-§6.1-CoreNatsConfig]
[traces-to: TPRD-§15.31-config-validation]
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Final

from motadata_py_sdk.events.corenats._const import (
    DEFAULT_FLUSH_TIMEOUT,
    DEFAULT_MAX_CONCURRENT_FLUSH,
    DEFAULT_REQUEST_TIMEOUT,
)
from motadata_py_sdk.events.utils import ValidationError

# NATS server URL accepts ``nats://``, ``tls://``, ``ws://``, ``wss://``
# (mirror nats-py / Go). Host part is loose — IP, hostname, or
# ``host:port``. Empty string OR no scheme is rejected.
_NATS_URL_REGEX: Final[re.Pattern[str]] = re.compile(
    r"^(?:nats|tls|ws|wss)://[^/\s]+(?::\d+)?(?:/.*)?$",
)
"""Allowed scheme set mirrors nats-py 2.x; loose host validator.

[traces-to: TPRD-§6.1-server-url]
"""

# Hard cap on max_payload — mirrors NATS server's MAX_PAYLOAD ceiling
# (1 GiB; well above the 64 MiB practical default the Go SDK treats as
# safe). Reject obviously-bogus values that would overflow downstream
# arithmetic.
_MAX_PAYLOAD_CEILING: Final[int] = 1 << 30  # 1 GiB
"""[traces-to: TPRD-§6.1-max-payload-ceiling]"""


def _default_servers() -> list[str]:
    """Default to a single localhost:4222 server (nats-py default)."""
    return ["nats://127.0.0.1:4222"]


@dataclass(frozen=True, slots=True)
class CoreNatsConfig:
    """Construction config for :mod:`motadata_py_sdk.events.corenats` clients.

    All fields are immutable post-construction (``frozen=True``); the
    instance has no ``__dict__`` (``slots=True``) so attribute typos at
    runtime raise :class:`AttributeError` instead of silently shadowing.

    Args:
        servers: NATS server URL list (e.g. ``["nats://host:4222"]``).
            Must be non-empty; each entry must match :data:`_NATS_URL_REGEX`.
        max_payload: Stored on :class:`Publisher` for caller introspection;
            NOT enforced in ``publish`` (mirror Go — caller relies on the
            NATS server's ``MaxPayloadError``). Must be ``> 0`` and
            ``<= 1 GiB``.
        request_timeout: Default timeout (seconds) for :meth:`Publisher.request`
            when no explicit timeout is supplied. Must be ``> 0``.
        flush_timeout: Timeout (seconds) for :meth:`Publisher.close`'s
            underlying ``nc.flush(timeout)``. Must be ``> 0``.
        max_batch_size: Default size-trigger threshold for
            :class:`BatchPublisher`. ``0`` disables size-trigger.
            Must be ``>= 0``.
        flush_interval: Default time-trigger interval (seconds) for
            :class:`BatchPublisher` auto-flush. ``0.0`` disables the
            background task. Must be ``>= 0``.
        concurrent_flush: Default mode for :meth:`BatchPublisher.flush` —
            ``True`` runs publishes via :func:`asyncio.gather`.
        max_flush_workers: Default upper bound on concurrent flush workers.
            Must be ``> 0``.

    Raises:
        ValidationError: any field fails the rules above. Message format
            ``"validation error: <field>: <reason>"``.

    [traces-to: TPRD-§6.1-CoreNatsConfig]
    [traces-to: TPRD-§15.31-config-validation]
    """

    servers: list[str] = field(default_factory=_default_servers)
    max_payload: int = 1 << 20  # 1 MiB default mirrors NATS server default.
    request_timeout: float = DEFAULT_REQUEST_TIMEOUT
    flush_timeout: float = DEFAULT_FLUSH_TIMEOUT
    max_batch_size: int = 0
    flush_interval: float = 0.0
    concurrent_flush: bool = False
    max_flush_workers: int = DEFAULT_MAX_CONCURRENT_FLUSH

    def __post_init__(self) -> None:
        """Validate every field; raise :class:`ValidationError` on bad input.

        Runs once at construction (CONV-5; TPRD §15.31). Frozen-dataclass
        semantics mean post-construction mutation is impossible, so
        validation here IS the single source of truth for invariants.

        [traces-to: TPRD-§15.31-config-validation]
        """
        # servers: non-empty list of strings, each matching the URL regex.
        if not isinstance(self.servers, list):
            raise ValidationError(
                field="servers",
                message="must be a list of NATS URL strings",
                value=self.servers,
            )
        if len(self.servers) == 0:
            raise ValidationError(
                field="servers",
                message="must contain at least one NATS server URL",
                value=self.servers,
            )
        for i, url in enumerate(self.servers):
            if not isinstance(url, str):
                raise ValidationError(
                    field=f"servers[{i}]",
                    message="must be a string",
                    value=url,
                )
            if not _NATS_URL_REGEX.match(url):
                raise ValidationError(
                    field=f"servers[{i}]",
                    message=(
                        "must match nats://|tls://|ws://|wss:// scheme "
                        "with non-empty host (and optional :port / path)"
                    ),
                    value=url,
                )

        # max_payload: int in (0, 1 GiB].
        if not isinstance(self.max_payload, int) or isinstance(self.max_payload, bool):
            msg = (
                "must be an int (got bool)"
                if isinstance(self.max_payload, bool)
                else "must be an int"
            )
            raise ValidationError(
                field="max_payload",
                message=msg,
                value=self.max_payload,
            )
        if self.max_payload <= 0:
            raise ValidationError(
                field="max_payload",
                message="must be > 0 bytes",
                value=self.max_payload,
            )
        if self.max_payload > _MAX_PAYLOAD_CEILING:
            raise ValidationError(
                field="max_payload",
                message=f"must be <= {_MAX_PAYLOAD_CEILING} bytes (1 GiB ceiling)",
                value=self.max_payload,
            )

        # request_timeout / flush_timeout: float > 0.
        for fname in ("request_timeout", "flush_timeout"):
            v = getattr(self, fname)
            if not isinstance(v, (int, float)) or isinstance(v, bool):
                raise ValidationError(
                    field=fname,
                    message="must be a positive number (seconds)",
                    value=v,
                )
            if v <= 0:
                raise ValidationError(
                    field=fname,
                    message="must be > 0 seconds",
                    value=v,
                )

        # max_batch_size: int >= 0.
        if not isinstance(self.max_batch_size, int) or isinstance(self.max_batch_size, bool):
            raise ValidationError(
                field="max_batch_size",
                message="must be a non-negative int",
                value=self.max_batch_size,
            )
        if self.max_batch_size < 0:
            raise ValidationError(
                field="max_batch_size",
                message="must be >= 0 (0 disables size-trigger)",
                value=self.max_batch_size,
            )

        # flush_interval: number >= 0.
        if (
            not isinstance(self.flush_interval, (int, float))
            or isinstance(self.flush_interval, bool)
        ):
            raise ValidationError(
                field="flush_interval",
                message="must be a non-negative number (seconds)",
                value=self.flush_interval,
            )
        if self.flush_interval < 0:
            raise ValidationError(
                field="flush_interval",
                message="must be >= 0.0 (0.0 disables auto-flush task)",
                value=self.flush_interval,
            )

        # concurrent_flush: strictly bool.
        if not isinstance(self.concurrent_flush, bool):
            raise ValidationError(
                field="concurrent_flush",
                message="must be a bool",
                value=self.concurrent_flush,
            )

        # max_flush_workers: int > 0.
        if not isinstance(self.max_flush_workers, int) or isinstance(self.max_flush_workers, bool):
            raise ValidationError(
                field="max_flush_workers",
                message="must be a positive int",
                value=self.max_flush_workers,
            )
        if self.max_flush_workers <= 0:
            raise ValidationError(
                field="max_flush_workers",
                message="must be > 0",
                value=self.max_flush_workers,
            )


__all__ = ["CoreNatsConfig"]
