"""Shared fixtures for ``events.corenats`` unit tests.

Provides:
* ``make_msg`` — factory for a structurally-typed ``NatsMsg`` test double.
* ``mock_nc`` — ``AsyncMock`` shaped like ``nats.aio.client.Client`` for the
  narrow surface this slice consumes (``publish`` / ``request`` /
  ``subscribe`` / ``flush``). Per the ``client-mock-strategy`` skill:
  mock the caller-owned interface, not the SDK's own classes.

[traces-to: TPRD-§6.5]
"""

from __future__ import annotations

from dataclasses import dataclass
from unittest.mock import AsyncMock

import pytest


@dataclass
class FakeMsg:
    """Lightweight ``NatsMsg``-shaped double.

    Mirrors ``nats.aio.msg.Msg``'s 4-field surface (``subject`` / ``data`` /
    ``headers`` / ``reply``); stays a plain ``@dataclass`` so tests can
    assert on field mutation directly.
    """

    subject: str = ""
    data: bytes = b""
    headers: dict[str, str] | None = None
    reply: str = ""


@pytest.fixture
def make_msg() -> object:
    """Factory returning fresh ``FakeMsg`` instances per call.

    Usage::

        msg = make_msg(data=b"hello", headers={"X-Tenant-ID": "t1"})
    """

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

    Provides AsyncMock-typed ``publish`` / ``request`` / ``subscribe`` /
    ``flush`` / ``drain``; ``is_connected`` defaults to ``True`` so
    ``Subscriber._check_ready`` passes without further setup.
    """
    nc = AsyncMock(name="nc")
    # Default to "connected" so subscribe() doesn't trip the guard.
    nc.is_connected = True
    return nc
