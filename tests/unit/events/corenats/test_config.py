"""Unit tests for ``CoreNatsConfig`` (TPRD §6.1 + CONV-5 + §15.31).

Strategy: table-driven validation per ``pytest-table-tests`` skill — every
``__post_init__`` invariant gets one positive case (passes) plus one or more
negative cases (raises :class:`ValidationError`). Frozen+slots invariants
get standalone tests.

[traces-to: TPRD-§6.1-CoreNatsConfig]
[traces-to: TPRD-§15.31-config-validation]
"""

from __future__ import annotations

from dataclasses import FrozenInstanceError
from typing import Any

import pytest

from motadata_py_sdk.events.corenats import CoreNatsConfig
from motadata_py_sdk.events.corenats._const import (
    DEFAULT_FLUSH_TIMEOUT,
    DEFAULT_MAX_CONCURRENT_FLUSH,
    DEFAULT_REQUEST_TIMEOUT,
)
from motadata_py_sdk.events.utils import ValidationError

# --- Happy path: default construction ---------------------------------------


def test_default_construction_succeeds() -> None:
    cfg = CoreNatsConfig()
    assert cfg.servers == ["nats://127.0.0.1:4222"]
    assert cfg.max_payload == 1 << 20
    assert cfg.request_timeout == DEFAULT_REQUEST_TIMEOUT
    assert cfg.flush_timeout == DEFAULT_FLUSH_TIMEOUT
    assert cfg.max_batch_size == 0
    assert cfg.flush_interval == 0.0
    assert cfg.concurrent_flush is False
    assert cfg.max_flush_workers == DEFAULT_MAX_CONCURRENT_FLUSH


def test_explicit_construction_round_trips() -> None:
    cfg = CoreNatsConfig(
        servers=["nats://h1:4222", "tls://h2:4223"],
        max_payload=2 * 1024 * 1024,
        request_timeout=10.0,
        flush_timeout=2.0,
        max_batch_size=200,
        flush_interval=0.05,
        concurrent_flush=True,
        max_flush_workers=32,
    )
    assert cfg.max_batch_size == 200
    assert cfg.concurrent_flush is True
    assert cfg.max_flush_workers == 32


# --- Frozen + slots invariants ----------------------------------------------


def test_frozen_attribute_assignment_raises() -> None:
    cfg = CoreNatsConfig()
    with pytest.raises(FrozenInstanceError):
        cfg.max_payload = 4096  # type: ignore[misc]


def test_slots_typo_attribute_raises() -> None:
    """Slots typo should fail loudly; CPython surfaces the frozen check first
    (FrozenInstanceError or its underlying TypeError, depending on minor)."""
    cfg = CoreNatsConfig()
    with pytest.raises((FrozenInstanceError, AttributeError, TypeError)):
        cfg.maxpayload = 4096  # type: ignore[attr-defined]


# --- servers validation table ------------------------------------------------


@pytest.mark.parametrize(
    ("servers", "field_match"),
    [
        ([], "servers"),
        ("nats://localhost:4222", "servers"),  # not a list
        ([42], "servers[0]"),  # not a string
        ([""], "servers[0]"),  # empty string
        (["http://nope:4222"], "servers[0]"),  # bad scheme
        (["localhost:4222"], "servers[0]"),  # missing scheme
        (["nats://"], "servers[0]"),  # missing host
    ],
    ids=[
        "empty-list",
        "not-a-list",
        "non-string-element",
        "empty-string-element",
        "bad-scheme",
        "missing-scheme",
        "missing-host",
    ],
)
def test_servers_invalid_raises(servers: Any, field_match: str) -> None:
    with pytest.raises(ValidationError) as exc_info:
        CoreNatsConfig(servers=servers)  # type: ignore[arg-type]
    assert field_match in str(exc_info.value)


@pytest.mark.parametrize(
    "url",
    [
        "nats://127.0.0.1:4222",
        "nats://nats.local",
        "tls://nats:4443",
        "ws://w.example:80/path",
        "wss://w.example:443/socket",
        "nats://host:4222/some/path",
    ],
)
def test_servers_valid_url_shapes_accepted(url: str) -> None:
    CoreNatsConfig(servers=[url])  # must not raise


# --- max_payload validation --------------------------------------------------


@pytest.mark.parametrize(
    "bad",
    [0, -1, -1024, (1 << 30) + 1, "1024", 1.5, True, False],
    ids=["zero", "neg-1", "neg-1024", "over-1GiB", "str", "float", "bool-True", "bool-False"],
)
def test_max_payload_invalid_raises(bad: Any) -> None:
    with pytest.raises(ValidationError) as exc_info:
        CoreNatsConfig(max_payload=bad)
    assert "max_payload" in str(exc_info.value)


@pytest.mark.parametrize("good", [1, 1024, 1 << 20, 1 << 30])
def test_max_payload_valid_accepted(good: int) -> None:
    cfg = CoreNatsConfig(max_payload=good)
    assert cfg.max_payload == good


# --- request_timeout / flush_timeout ----------------------------------------


@pytest.mark.parametrize(
    ("field_name", "bad"),
    [
        ("request_timeout", 0),
        ("request_timeout", -1.0),
        ("request_timeout", "30"),
        ("request_timeout", True),
        ("flush_timeout", 0),
        ("flush_timeout", -0.001),
        ("flush_timeout", None),
    ],
)
def test_timeout_invalid_raises(field_name: str, bad: Any) -> None:
    with pytest.raises(ValidationError) as exc_info:
        CoreNatsConfig(**{field_name: bad})  # type: ignore[arg-type]
    assert field_name in str(exc_info.value)


# --- max_batch_size ----------------------------------------------------------


@pytest.mark.parametrize(
    "bad", [-1, -100, "10", 1.5, True, False],
    ids=["neg-1", "neg-100", "str", "float", "bool-True", "bool-False"],
)
def test_max_batch_size_invalid_raises(bad: Any) -> None:
    with pytest.raises(ValidationError) as exc_info:
        CoreNatsConfig(max_batch_size=bad)
    assert "max_batch_size" in str(exc_info.value)


@pytest.mark.parametrize("good", [0, 1, 100, 10_000])
def test_max_batch_size_valid_accepted(good: int) -> None:
    cfg = CoreNatsConfig(max_batch_size=good)
    assert cfg.max_batch_size == good


# --- flush_interval ----------------------------------------------------------


@pytest.mark.parametrize("bad", [-0.001, -1.0, "0.5", True])
def test_flush_interval_invalid_raises(bad: Any) -> None:
    with pytest.raises(ValidationError) as exc_info:
        CoreNatsConfig(flush_interval=bad)
    assert "flush_interval" in str(exc_info.value)


@pytest.mark.parametrize("good", [0.0, 0.001, 0.05, 5.0])
def test_flush_interval_valid_accepted(good: float) -> None:
    cfg = CoreNatsConfig(flush_interval=good)
    assert cfg.flush_interval == good


# --- concurrent_flush --------------------------------------------------------


@pytest.mark.parametrize("bad", [0, 1, "true", "false", None, []])
def test_concurrent_flush_invalid_raises(bad: Any) -> None:
    with pytest.raises(ValidationError) as exc_info:
        CoreNatsConfig(concurrent_flush=bad)  # type: ignore[arg-type]
    assert "concurrent_flush" in str(exc_info.value)


# --- max_flush_workers -------------------------------------------------------


@pytest.mark.parametrize(
    "bad", [0, -1, "64", 1.5, True],
    ids=["zero", "neg-1", "str", "float", "bool"],
)
def test_max_flush_workers_invalid_raises(bad: Any) -> None:
    with pytest.raises(ValidationError) as exc_info:
        CoreNatsConfig(max_flush_workers=bad)
    assert "max_flush_workers" in str(exc_info.value)


@pytest.mark.parametrize("good", [1, 8, 64, 1024])
def test_max_flush_workers_valid_accepted(good: int) -> None:
    cfg = CoreNatsConfig(max_flush_workers=good)
    assert cfg.max_flush_workers == good


# --- factory smoke -----------------------------------------------------------


def test_factory_new_publisher_uses_config_max_payload() -> None:
    from unittest.mock import AsyncMock

    from motadata_py_sdk.events.corenats import new_publisher

    nc = AsyncMock(name="nc")
    cfg = CoreNatsConfig(max_payload=4096)
    pub = new_publisher(cfg, nc=nc)
    assert pub.max_payload == 4096


def test_factory_new_batch_publisher_uses_config_knobs() -> None:
    from unittest.mock import AsyncMock

    from motadata_py_sdk.events.corenats import new_batch_publisher

    nc = AsyncMock(name="nc")
    cfg = CoreNatsConfig(
        max_batch_size=50,
        concurrent_flush=True,
        max_flush_workers=16,
    )
    bp = new_batch_publisher(cfg, nc=nc)
    # Inspect via __slots__ private attrs (these are package-internal).
    assert bp._max_batch_size == 50  # type: ignore[attr-defined]
    assert bp._concurrent_flush is True  # type: ignore[attr-defined]
    assert bp._max_flush_workers == 16  # type: ignore[attr-defined]


def test_factory_new_subscriber_passes_on_error_hook() -> None:
    from unittest.mock import AsyncMock

    from motadata_py_sdk.events.corenats import new_subscriber

    nc = AsyncMock(name="nc")
    nc.is_connected = True
    seen: list[BaseException] = []

    async def hook(exc: BaseException) -> None:
        seen.append(exc)

    cfg = CoreNatsConfig()
    sub = new_subscriber(cfg, nc=nc, on_error=hook)
    assert sub._on_error is hook  # type: ignore[attr-defined]
