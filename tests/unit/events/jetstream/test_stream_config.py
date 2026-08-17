"""Table-driven tests for :class:`StreamConfig` (TPRD §7.1).

Covers CONV-5 ``__post_init__`` validation: name regex, subjects regex +
non-empty, non-negative numeric knobs, replicas ∈ {1,3,5}, description
length cap. Per ``pytest-table-tests`` skill.

[traces-to: TPRD-§7.1-StreamConfig]
"""

from __future__ import annotations

import pytest

from motadata_py_sdk.events.jetstream._stream_config import (
    Retention,
    StorageType,
    StreamConfig,
)
from motadata_py_sdk.events.utils import ValidationError


# --- happy path -------------------------------------------------------------


def test_streamconfig_minimum_required_fields() -> None:
    """Only ``name`` + ``subjects`` are required; defaults fill the rest."""
    cfg = StreamConfig(name="S1", subjects=["evt.s1.>"])
    assert cfg.name == "S1"
    assert cfg.subjects == ["evt.s1.>"]
    assert cfg.retention is Retention.LIMITS
    assert cfg.storage is StorageType.FILE
    assert cfg.replicas == 1
    assert cfg.max_msgs == 0
    assert cfg.max_bytes == 0
    assert cfg.max_age == 0.0
    assert cfg.max_msg_size == 0
    assert cfg.description == ""


def test_streamconfig_full_field_set() -> None:
    """Every field accepts a sensible value without raising."""
    cfg = StreamConfig(
        name="orders-v2",
        subjects=["orders.created", "orders.updated"],
        retention=Retention.WORK_QUEUE,
        max_msgs=1_000_000,
        max_bytes=1 << 30,
        max_age=86_400.0,
        max_msg_size=1 << 20,
        replicas=3,
        storage=StorageType.MEMORY,
        description="payment orders v2",
        max_msgs_per_subject=10_000,
        discard_new_per_subject=True,
        allow_rollup=True,
        deny_delete=True,
        deny_purge=True,
    )
    assert cfg.replicas == 3
    assert cfg.storage is StorageType.MEMORY
    assert cfg.max_msgs_per_subject == 10_000


# --- validation table -------------------------------------------------------


@pytest.mark.parametrize(
    ("kwargs", "marker"),
    [
        ({"name": "", "subjects": ["a"]}, "validation error: name: "),
        ({"name": "bad name", "subjects": ["a"]}, "validation error: name: "),
        ({"name": "ok", "subjects": []}, "validation error: subjects: "),
        ({"name": "ok", "subjects": ["bad subject!"]}, r"validation error: subjects\[0\]"),
        ({"name": "ok", "subjects": ["a"], "max_msgs": -1}, "validation error: max_msgs: "),
        ({"name": "ok", "subjects": ["a"], "max_bytes": -1}, "validation error: max_bytes: "),
        ({"name": "ok", "subjects": ["a"], "max_age": -1.0}, "validation error: max_age: "),
        (
            {"name": "ok", "subjects": ["a"], "max_msg_size": -1},
            "validation error: max_msg_size: ",
        ),
        ({"name": "ok", "subjects": ["a"], "replicas": 2}, "validation error: replicas: "),
        ({"name": "ok", "subjects": ["a"], "replicas": 4}, "validation error: replicas: "),
        ({"name": "ok", "subjects": ["a"], "replicas": 0}, "validation error: replicas: "),
        (
            {"name": "ok", "subjects": ["a"], "description": "x" * 1025},
            "validation error: description: ",
        ),
    ],
    ids=[
        "empty_name",
        "name_with_space",
        "empty_subjects",
        "subject_with_space",
        "negative_max_msgs",
        "negative_max_bytes",
        "negative_max_age",
        "negative_max_msg_size",
        "replicas_2",
        "replicas_4",
        "replicas_0",
        "description_too_long",
    ],
)
def test_streamconfig_validation_rejections(
    kwargs: dict[str, object], marker: str,
) -> None:
    with pytest.raises(ValidationError, match=marker):
        StreamConfig(**kwargs)  # type: ignore[arg-type]


def test_streamconfig_replicas_3_5_accepted() -> None:
    StreamConfig(name="ok", subjects=["a"], replicas=1)
    StreamConfig(name="ok", subjects=["a"], replicas=3)
    StreamConfig(name="ok", subjects=["a"], replicas=5)


def test_streamconfig_subject_with_wildcards_accepted() -> None:
    """Subject regex permits ``.>`` and ``.*`` wildcards (per _SUBJECT_REGEX)."""
    StreamConfig(name="ok", subjects=["evt.>", "orders.*", "audit.foo.bar"])


# --- frozen + slots invariants ---------------------------------------------


def test_streamconfig_is_frozen() -> None:
    """CONV-2: frozen dataclass — direct attr assignment forbidden."""
    cfg = StreamConfig(name="ok", subjects=["a"])
    with pytest.raises(Exception):
        cfg.name = "rebound"  # type: ignore[misc]


def test_streamconfig_uses_slots() -> None:
    """CONV-2: slots=True — no ``__dict__`` slot."""
    cfg = StreamConfig(name="ok", subjects=["a"])
    assert not hasattr(cfg, "__dict__")
