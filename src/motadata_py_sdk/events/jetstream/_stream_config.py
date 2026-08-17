"""``StreamConfig`` + ``Retention`` / ``StorageType`` enums (TPRD §7.1).

CONV-2: ``frozen=True, slots=True`` — StreamConfig is read-only after
construction; mutate via Stream.add_subjects/remove_subjects/set_subjects
(which round-trip through the JetStream API).

CONV-5 + §15.31: ``__post_init__`` runs at construction; raises
:class:`ValidationError` (``field=...``, ``message=...``, ``value=...``)
on bad input. Go SDK has no equivalent runtime check (it surfaces failures
at the JetStream API call); Python tightens here per ``python-class-design``
skill.

CONV-12 / single-source-of-truth (per TPRD §15.32): regex validators come
from :mod:`motadata_py_sdk.events.utils._validators` — never re-define
``_STREAM_NAME_REGEX`` etc. here.

[traces-to: TPRD-§7.1-StreamConfig]
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum

from motadata_py_sdk.events.utils import ValidationError
from motadata_py_sdk.events.utils._validators import (
    _MAX_DESCRIPTION_LEN,
    _STREAM_NAME_REGEX,
    _SUBJECT_REGEX,
)


class Retention(Enum):
    """JetStream retention policy (TPRD §7.1).

    Values are byte-exact strings the wire layer forwards to nats-py;
    callers normally use the enum form rather than the raw string.
    """

    LIMITS = "limits"
    INTEREST = "interest"
    WORK_QUEUE = "work_queue"


class StorageType(Enum):
    """JetStream stream storage backend (TPRD §7.1)."""

    FILE = "file"
    MEMORY = "memory"


@dataclass(frozen=True, slots=True)
class StreamConfig:
    """Validated declaration of a JetStream stream (TPRD §7.1).

    Construction-time invariants (raised as :class:`ValidationError` per
    CONV-5 fix at H5-rev-3 D3 iter 3):

    * ``name`` non-empty + matches ``_STREAM_NAME_REGEX``.
    * ``subjects`` non-empty; every entry matches ``_SUBJECT_REGEX``.
    * ``max_msgs`` / ``max_bytes`` / ``max_age`` / ``max_msg_size`` >= 0.
    * ``replicas`` ∈ {1, 3, 5}.
    * ``description`` length <= ``_MAX_DESCRIPTION_LEN`` (1024).

    Hard-coded mirrors (INV-8; not exposed as fields):

    * ``Discard = DiscardOld``
    * ``Duplicates = 120s`` (see :data:`HARDCODED_DUPLICATES_WINDOW`)
    * ``AllowDirect = True``

    [traces-to: TPRD-§7.1-StreamConfig]
    [constraint: wire-exact bench/N/A]
    """

    name: str
    subjects: list[str]
    retention: Retention = Retention.LIMITS
    max_msgs: int = 0
    max_bytes: int = 0
    max_age: float = 0.0
    max_msg_size: int = 0
    replicas: int = 1
    storage: StorageType = StorageType.FILE
    description: str = ""
    # Limits-retention-only fields (silently dropped on other policies):
    max_msgs_per_subject: int = 0
    discard_new_per_subject: bool = False
    allow_rollup: bool = False
    deny_delete: bool = False
    deny_purge: bool = False

    def __post_init__(self) -> None:
        if not self.name or not _STREAM_NAME_REGEX.match(self.name):
            raise ValidationError(
                field="name",
                message=(
                    "must be non-empty and match "
                    f"{_STREAM_NAME_REGEX.pattern!r}"
                ),
                value=self.name,
            )
        if not self.subjects:
            raise ValidationError(
                field="subjects",
                message="must contain at least one subject",
                value=self.subjects,
            )
        for i, s in enumerate(self.subjects):
            if not _SUBJECT_REGEX.match(s):
                raise ValidationError(
                    field=f"subjects[{i}]",
                    message=f"must match {_SUBJECT_REGEX.pattern!r}",
                    value=s,
                )
        if self.max_msgs < 0:
            raise ValidationError(
                field="max_msgs",
                message="must be >= 0",
                value=self.max_msgs,
            )
        if self.max_bytes < 0:
            raise ValidationError(
                field="max_bytes",
                message="must be >= 0",
                value=self.max_bytes,
            )
        if self.max_age < 0:
            raise ValidationError(
                field="max_age",
                message="must be >= 0",
                value=self.max_age,
            )
        if self.max_msg_size < 0:
            raise ValidationError(
                field="max_msg_size",
                message="must be >= 0",
                value=self.max_msg_size,
            )
        if self.replicas not in (1, 3, 5):
            raise ValidationError(
                field="replicas",
                message="must be 1, 3, or 5",
                value=self.replicas,
            )
        if len(self.description) > _MAX_DESCRIPTION_LEN:
            raise ValidationError(
                field="description",
                message=f"length must be <= {_MAX_DESCRIPTION_LEN}",
                value=len(self.description),
            )


# Internal helper for Stream impl: silently dedup while preserving order.
def _dedup_preserve_order(items: list[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for x in items:
        if x in seen:
            continue
        seen.add(x)
        out.append(x)
    return out


__all__ = [
    "Retention",
    "StorageType",
    "StreamConfig",
    "_dedup_preserve_order",
    "field",
]
