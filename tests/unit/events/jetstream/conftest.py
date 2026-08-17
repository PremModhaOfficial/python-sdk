"""Shared fixtures for ``events.jetstream`` unit tests.

Mirrors ``events/corenats/conftest.py``: provides a ``FakeMsg`` double + an
``AsyncMock``-shaped ``mock_js`` (``nats.js.JetStreamContext``-shaped). Per
the ``client-mock-strategy`` skill: mock the caller-owned interface, not the
SDK's own classes (``Stream`` / ``JsPublisher`` / ``Consumer``).

[traces-to: TPRD-§7]
"""

from __future__ import annotations

from dataclasses import dataclass
from unittest.mock import AsyncMock, MagicMock

import pytest


@dataclass
class FakeMsg:
    """Lightweight ``NatsMsg``-shaped double mirroring ``nats.aio.msg.Msg``."""

    subject: str = ""
    data: bytes = b""
    headers: dict[str, str] | None = None
    reply: str = ""


@pytest.fixture
def make_msg() -> object:
    """Factory returning fresh ``FakeMsg`` per call."""

    def _make(
        subject: str = "",
        data: bytes = b"",
        headers: dict[str, str] | None = None,
        reply: str = "",
    ) -> FakeMsg:
        return FakeMsg(subject=subject, data=data, headers=headers, reply=reply)

    return _make


@pytest.fixture
def mock_nc() -> AsyncMock:
    """``nats.aio.client.Client``-shaped ``AsyncMock``.

    Provides ``flush`` so ``JsPublisher.close`` can complete; mirrors the
    corenats fixture so test code stays consistent across slices.
    """
    nc = AsyncMock(name="nc")
    nc.is_connected = True
    return nc


@pytest.fixture
def mock_js() -> AsyncMock:
    """``nats.js.JetStreamContext``-shaped ``AsyncMock`` (narrow surface).

    Provides AsyncMock-typed ``add_stream`` / ``update_stream`` /
    ``stream_info`` / ``streams_info`` / ``purge_stream`` / ``delete_stream``
    / ``add_consumer`` / ``consumer_info`` / ``delete_consumer`` /
    ``publish_msg`` / ``pull_subscribe``.

    Tests override individual ``return_value`` / ``side_effect`` per case.
    """
    js = AsyncMock(name="js")
    return js


@pytest.fixture
def mock_pub_ack() -> MagicMock:
    """``nats.js.api.PubAck``-shaped MagicMock with stream/sequence/domain."""
    ack = MagicMock(name="pub_ack")
    ack.stream = "S1"
    ack.seq = 42
    ack.domain = ""
    return ack
