"""``ConsumerConfig`` + ``TenantConsumerConfig`` (TPRD §7.3).

CONV-2: NOT ``frozen=True`` — ConsumerConfig keeps mutable list fields
(``filter_subjects``, ``metadata``) consistent with the api.py.stub. The
__post_init__ check applies once at construction; downstream code MUST
treat these as immutable by convention.

CONV-5: ``__post_init__`` validates per ``python-class-design`` skill;
raises :class:`ValidationError`. Defaults of 0 / ``[]`` are SENTINELS — the
Consumer impl substitutes the documented defaults at registration time, so
0 is permitted here. Strictly negative timing knobs are rejected.

CONV-12 / single-source-of-truth (TPRD §15.32): the ``_TENANT_ID_REGEX``
used by :class:`TenantConsumerConfig` is the SAME regex enforced by
``TenantKVStore`` / ``TenantObjectStore`` (slice 7) — never re-declare it.

[traces-to: TPRD-§7.3-ConsumerConfig]
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum

from motadata_py_sdk.events.utils import MaxTenantIDLength, ValidationError
from motadata_py_sdk.events.utils._validators import (
    _CONSUMER_NAME_REGEX,
    _MAX_DESCRIPTION_LEN,
    _STREAM_NAME_REGEX,
    _SUBJECT_REGEX,
    _TENANT_ID_REGEX,
)


class DeliverPolicy(Enum):
    """JetStream consumer deliver policy (TPRD §7.3)."""

    ALL = "all"
    LAST = "last"
    NEW = "new"
    BY_START_SEQUENCE = "by_start_sequence"
    BY_START_TIME = "by_start_time"


@dataclass
class ConsumerConfig:
    """Validated declaration of a JetStream consumer (TPRD §7.3).

    Hard-coded (NOT exposed):

    * ``ack_policy = AckExplicitPolicy``
    * ``durable = name`` (always durable; no ephemeral mode)

    Validation invariants (raised as :class:`ValidationError` per CONV-5
    fix at H5-rev-3 D3 iter 3):

    * ``stream`` non-empty + matches ``_STREAM_NAME_REGEX``.
    * ``name`` non-empty + matches ``_CONSUMER_NAME_REGEX``.
    * each ``filter_subjects`` entry matches ``_SUBJECT_REGEX``.
    * ``ack_wait`` >= 0 (0 = use default at registration).
    * ``max_deliver`` >= -1 (-1 = unlimited; 0 = use default).
    * ``max_ack_pending`` >= 0 (0 = use default).
    * ``description`` length <= ``_MAX_DESCRIPTION_LEN`` (1024).

    [traces-to: TPRD-§7.3-ConsumerConfig]
    """

    stream: str
    name: str
    filter_subjects: list[str] = field(default_factory=list)
    ack_wait: float = 30.0
    max_deliver: int = 5
    max_ack_pending: int = 1000
    deliver_policy: DeliverPolicy = DeliverPolicy.ALL
    description: str = ""
    metadata: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.stream or not _STREAM_NAME_REGEX.match(self.stream):
            raise ValidationError(
                field="stream",
                message=(
                    "must be non-empty and match "
                    f"{_STREAM_NAME_REGEX.pattern!r}"
                ),
                value=self.stream,
            )
        if not self.name or not _CONSUMER_NAME_REGEX.match(self.name):
            raise ValidationError(
                field="name",
                message=(
                    "must be non-empty and match "
                    f"{_CONSUMER_NAME_REGEX.pattern!r}"
                ),
                value=self.name,
            )
        for i, s in enumerate(self.filter_subjects):
            if not _SUBJECT_REGEX.match(s):
                raise ValidationError(
                    field=f"filter_subjects[{i}]",
                    message=f"must match {_SUBJECT_REGEX.pattern!r}",
                    value=s,
                )
        if self.ack_wait < 0:
            raise ValidationError(
                field="ack_wait",
                message="must be >= 0",
                value=self.ack_wait,
            )
        if self.max_deliver < -1:
            raise ValidationError(
                field="max_deliver",
                message="must be >= -1 (-1 = unlimited)",
                value=self.max_deliver,
            )
        if self.max_ack_pending < 0:
            raise ValidationError(
                field="max_ack_pending",
                message="must be >= 0",
                value=self.max_ack_pending,
            )
        if len(self.description) > _MAX_DESCRIPTION_LEN:
            raise ValidationError(
                field="description",
                message=f"length must be <= {_MAX_DESCRIPTION_LEN}",
                value=len(self.description),
            )


@dataclass
class TenantConsumerConfig:
    """Tenant-scoped consumer config (TPRD §7.3).

    Auto-derives at create-time:

    * ``name = consumer_name(module, tenant_id) == f'{module}-{tenant_id}'``
    * ``filter_subjects = [f'{stream}.{tenant_id}.>']`` if empty

    Validation REUSES :class:`ConsumerConfig` invariants for
    stream/filter/ack knobs; ADDS the ``_TENANT_ID_REGEX`` check that
    matches ``TenantKVStore`` / ``TenantObjectStore`` per TPRD §15.32 —
    single source of truth across the tenant overlays.

    [traces-to: TPRD-§7.3-TenantConsumerConfig]
    [traces-to: TPRD-§15.32]
    """

    stream: str
    module: str
    tenant_id: str
    filter_subjects: list[str] = field(default_factory=list)
    ack_wait: float = 30.0
    max_deliver: int = 5
    max_ack_pending: int = 1000
    deliver_policy: DeliverPolicy = DeliverPolicy.ALL
    description: str = ""
    metadata: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.stream or not _STREAM_NAME_REGEX.match(self.stream):
            raise ValidationError(
                field="stream",
                message=(
                    "must be non-empty and match "
                    f"{_STREAM_NAME_REGEX.pattern!r}"
                ),
                value=self.stream,
            )
        if not self.module or not _CONSUMER_NAME_REGEX.match(self.module):
            raise ValidationError(
                field="module",
                message=(
                    "must be non-empty and match "
                    f"{_CONSUMER_NAME_REGEX.pattern!r}"
                ),
                value=self.module,
            )
        # §15.32 single-source-of-truth: same regex as Tenant KV / Object stores.
        if not self.tenant_id or not _TENANT_ID_REGEX.match(self.tenant_id):
            raise ValidationError(
                field="tenant_id",
                message=(
                    "must be non-empty and match "
                    f"{_TENANT_ID_REGEX.pattern!r}"
                ),
                value=self.tenant_id,
            )
        if len(self.tenant_id) > MaxTenantIDLength:
            raise ValidationError(
                field="tenant_id",
                message=f"length must be <= {MaxTenantIDLength}",
                value=len(self.tenant_id),
            )
        for i, s in enumerate(self.filter_subjects):
            if not _SUBJECT_REGEX.match(s):
                raise ValidationError(
                    field=f"filter_subjects[{i}]",
                    message=f"must match {_SUBJECT_REGEX.pattern!r}",
                    value=s,
                )
        if self.ack_wait < 0:
            raise ValidationError(
                field="ack_wait",
                message="must be >= 0",
                value=self.ack_wait,
            )
        if self.max_deliver < -1:
            raise ValidationError(
                field="max_deliver",
                message="must be >= -1 (-1 = unlimited)",
                value=self.max_deliver,
            )
        if self.max_ack_pending < 0:
            raise ValidationError(
                field="max_ack_pending",
                message="must be >= 0",
                value=self.max_ack_pending,
            )
        if len(self.description) > _MAX_DESCRIPTION_LEN:
            raise ValidationError(
                field="description",
                message=f"length must be <= {_MAX_DESCRIPTION_LEN}",
                value=len(self.description),
            )


def consumer_name(module: str, tenant_id: str) -> str:
    """Return the deterministic durable name for a tenant-scoped consumer.

    Format: ``f'{module}-{tenant_id}'`` (TPRD §7.3). Used by
    :func:`new_tenant_consumer` / :func:`create_tenant_consumer` to derive
    the JetStream durable name when the caller did not supply one.

    [traces-to: TPRD-§7.3-consumer-name]
    """
    return f"{module}-{tenant_id}"


__all__ = [
    "ConsumerConfig",
    "DeliverPolicy",
    "TenantConsumerConfig",
    "consumer_name",
]
