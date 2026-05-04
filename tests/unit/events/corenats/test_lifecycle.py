"""Lifecycle invariants across all three corenats clients (TPRD §6.2-§6.4).

Cross-cutting tests focused on close-time discipline:

* Idempotent ``close`` on each of Publisher / BatchPublisher / Subscriber.
* No leaked asyncio tasks across full open→use→close cycles.
* Concurrent ``close`` calls coalesce safely (asyncio.Lock + boolean flag).
* Operations after close raise the correct sentinel.

Per the ``client-shutdown-lifecycle`` skill (manifested for nats-py-v1).

[traces-to: TPRD-§6.2-close]
[traces-to: TPRD-§6.3-close]
[traces-to: TPRD-§6.4-close]
"""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest

from motadata_py_sdk.events.corenats import (
    BatchPublisher,
    Publisher,
    Subscriber,
)
from motadata_py_sdk.events.utils import ErrConnectionClosed


def _fake_nats_sub(name: str = "ns") -> MagicMock:
    ns = MagicMock(name=name)
    ns.drain = AsyncMock(name=f"{name}.drain")
    return ns


# --- Publisher --------------------------------------------------------------


async def test_publisher_close_idempotent(
    mock_nc: AsyncMock, assert_no_leaked_tasks: None,
) -> None:
    pub = Publisher(mock_nc, max_payload=1024)
    await pub.close()
    await pub.close()
    await pub.close()
    mock_nc.flush.assert_awaited_once()  # only first call hit nc.flush


async def test_publisher_concurrent_close_calls_safe(
    mock_nc: AsyncMock, assert_no_leaked_tasks: None,
) -> None:
    """Two concurrent close() calls must coalesce: ``nc.flush`` invoked once."""
    pub = Publisher(mock_nc, max_payload=1024)
    await asyncio.gather(pub.close(), pub.close(), pub.close())
    assert mock_nc.flush.await_count == 1


async def test_publisher_post_close_publish_raises(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    pub = Publisher(mock_nc, max_payload=1024)
    await pub.close()
    with pytest.raises(ErrConnectionClosed):
        await pub.publish("e", make_msg(data=b"x"))  # type: ignore[operator]
    with pytest.raises(ErrConnectionClosed):
        await pub.request("e", make_msg(data=b"x"))  # type: ignore[operator]


# --- BatchPublisher ---------------------------------------------------------


async def test_batch_publisher_close_idempotent_no_autoflush(
    mock_nc: AsyncMock, assert_no_leaked_tasks: None,
) -> None:
    bp = BatchPublisher(Publisher(mock_nc, max_payload=1024))
    await bp.close()
    await bp.close()


async def test_batch_publisher_close_idempotent_with_autoflush(
    mock_nc: AsyncMock, assert_no_leaked_tasks: None,
) -> None:
    bp = BatchPublisher(
        Publisher(mock_nc, max_payload=1024), flush_interval=0.5,
    )
    await bp.close()
    await bp.close()
    # No leaked auto-flush task — assert_no_leaked_tasks fixture catches it.


async def test_batch_publisher_concurrent_close_calls_coalesce(
    mock_nc: AsyncMock, assert_no_leaked_tasks: None,
) -> None:
    bp = BatchPublisher(
        Publisher(mock_nc, max_payload=1024), flush_interval=0.5,
    )
    await asyncio.gather(bp.close(), bp.close(), bp.close())


# --- Subscriber -------------------------------------------------------------


async def test_subscriber_close_idempotent(
    mock_nc: AsyncMock, assert_no_leaked_tasks: None,
) -> None:
    sub_obj = Subscriber(mock_nc)
    await sub_obj.close()
    await sub_obj.close()


async def test_subscriber_concurrent_close_calls_coalesce(
    mock_nc: AsyncMock, assert_no_leaked_tasks: None,
) -> None:
    nats_sub = _fake_nats_sub()
    mock_nc.subscribe.return_value = nats_sub
    sub_obj = Subscriber(mock_nc)
    await sub_obj.subscribe("evt.a", AsyncMock())
    await asyncio.gather(sub_obj.close(), sub_obj.close(), sub_obj.close())
    nats_sub.drain.assert_awaited_once()  # drain runs exactly once


async def test_subscriber_post_close_subscribe_raises(
    mock_nc: AsyncMock, assert_no_leaked_tasks: None,
) -> None:
    sub_obj = Subscriber(mock_nc)
    await sub_obj.close()
    with pytest.raises(ErrConnectionClosed):
        await sub_obj.subscribe("e", AsyncMock())


# --- Full open→use→close cycle, no leaks -----------------------------------


async def test_full_cycle_publisher_no_task_leaks(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    pub = Publisher(mock_nc, max_payload=1024)
    for i in range(20):
        await pub.publish(f"evt.{i}", make_msg(data=b"x"))  # type: ignore[operator]
    await pub.close()


async def test_full_cycle_batch_publisher_no_task_leaks(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    bp = BatchPublisher(
        Publisher(mock_nc, max_payload=1024),
        max_batch_size=10,
        flush_interval=0.05,
    )
    try:
        for i in range(50):
            await bp.add(f"evt.{i}", make_msg(data=b"x"))  # type: ignore[operator]
        await asyncio.sleep(0.1)  # let auto-flush run a tick
    finally:
        await bp.close()


async def test_full_cycle_subscriber_no_task_leaks(
    mock_nc: AsyncMock, assert_no_leaked_tasks: None,
) -> None:
    nats_subs = [_fake_nats_sub(name=f"ns{i}") for i in range(5)]
    mock_nc.subscribe.side_effect = nats_subs
    sub_obj = Subscriber(mock_nc)
    handlers: list[AsyncMock] = []
    for i in range(5):
        h = AsyncMock(name=f"h{i}")
        handlers.append(h)
        await sub_obj.subscribe(f"evt.{i}", h)
    # Drive a few callbacks per sub.
    for call in mock_nc.subscribe.call_args_list:
        cb = call.kwargs["cb"]
        for _ in range(3):
            await cb(object())
    await sub_obj.close()
    for ns in nats_subs:
        ns.drain.assert_awaited_once()
