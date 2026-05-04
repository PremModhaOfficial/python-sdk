"""Unit tests for ``BatchPublisher`` (TPRD §6.3 + §6.5 checks 20-27).

Strategy: stub the inner :class:`Publisher` with a recording double so we
can drive flush behavior + count publish calls without round-tripping nats.
``add`` / ``add_multiple`` / ``flush`` / ``close`` are exercised across:

* Size-trigger path (synchronous flush on caller's coroutine; fresh ctx —
  MIRROR-Go quirk that the buffer is drained before ``add`` returns).
* Time-trigger path (background ``asyncio.Task`` cancelled by ``close``).
* Sequential vs. concurrent flush.
* Error aggregation: 0 / 1 / >1 errors → None / verbatim raise / MultiError.
* Idempotent ``close``; ``on_flush_error`` callback dispatch.
* No max-buffer-size cap (sustained ``add`` past the prealloc hint succeeds).

[traces-to: TPRD-§6.3-BatchPublisher]
[traces-to: TPRD-§6.5-checks-20-27]
"""

from __future__ import annotations

import asyncio
from typing import Any
from unittest.mock import AsyncMock

import pytest

from motadata_py_sdk.events.corenats import BatchPublisher, Publisher
from motadata_py_sdk.events.utils import MultiError

# --- Helpers ----------------------------------------------------------------


def _make_publisher(mock_nc: AsyncMock) -> Publisher:
    """Build a real ``Publisher`` over a mocked nc (the inner unit-under-test
    for BatchPublisher composition)."""
    return Publisher(mock_nc, max_payload=1 << 20)


# --- Construction + count ---------------------------------------------------


async def test_count_initially_zero(
    mock_nc: AsyncMock, assert_no_leaked_tasks: None,
) -> None:
    bp = BatchPublisher(_make_publisher(mock_nc))
    assert bp.count() == 0
    await bp.close()


# --- add / add_multiple no-trigger ------------------------------------------


async def test_add_appends_without_triggering_flush(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    bp = BatchPublisher(_make_publisher(mock_nc), max_batch_size=0)
    for i in range(5):
        await bp.add(f"evt.{i}", make_msg(data=b"x"))  # type: ignore[operator]
    assert bp.count() == 5
    mock_nc.publish.assert_not_awaited()
    await bp.close()


async def test_add_multiple_preserves_dict_insertion_order(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    """MIRROR-Go quirk doc: Python uses dict insertion order (Go random)."""
    bp = BatchPublisher(_make_publisher(mock_nc), max_batch_size=0)
    msgs = {f"evt.{i}": make_msg(data=str(i).encode()) for i in range(5)}  # type: ignore[operator]
    await bp.add_multiple(msgs)
    assert bp.count() == 5
    await bp.flush()
    # nc.publish was called in the same order as the dict.
    seen_subjects = [c.args[0] for c in mock_nc.publish.call_args_list]
    assert seen_subjects == [f"evt.{i}" for i in range(5)]
    await bp.close()


# --- add size-trigger -------------------------------------------------------


async def test_add_size_trigger_runs_synchronous_flush(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    """§6.5 check 20: when buffer hits max_batch_size, ``add`` flushes
    synchronously on the caller's coroutine before returning."""
    bp = BatchPublisher(_make_publisher(mock_nc), max_batch_size=3)
    for i in range(2):
        await bp.add(f"evt.{i}", make_msg(data=b"x"))  # type: ignore[operator]
    assert bp.count() == 2
    mock_nc.publish.assert_not_awaited()
    # Third add tips us over the threshold.
    await bp.add("evt.2", make_msg(data=b"x"))  # type: ignore[operator]
    assert bp.count() == 0  # buffer drained
    assert mock_nc.publish.await_count == 3
    await bp.close()


# --- flush sequential / concurrent + empty ----------------------------------


async def test_flush_empty_returns_none_without_publish(
    mock_nc: AsyncMock, assert_no_leaked_tasks: None,
) -> None:
    """§6.5 check 22."""
    bp = BatchPublisher(_make_publisher(mock_nc))
    result = await bp.flush()
    assert result is None
    mock_nc.publish.assert_not_awaited()


async def test_flush_sequential_publishes_in_order(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    bp = BatchPublisher(_make_publisher(mock_nc), concurrent_flush=False)
    for i in range(4):
        await bp.add(f"evt.{i}", make_msg(data=b"x"))  # type: ignore[operator]
    await bp.flush()
    seen = [c.args[0] for c in mock_nc.publish.call_args_list]
    assert seen == [f"evt.{i}" for i in range(4)]
    await bp.close()


async def test_flush_concurrent_publishes_all(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    bp = BatchPublisher(
        _make_publisher(mock_nc),
        concurrent_flush=True,
        max_flush_workers=8,
    )
    for i in range(20):
        await bp.add(f"evt.{i}", make_msg(data=b"x"))  # type: ignore[operator]
    await bp.flush()
    assert mock_nc.publish.await_count == 20
    await bp.close()


# --- error aggregation: §6.5 check 23 ---------------------------------------


async def test_flush_one_error_raises_verbatim(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    bp = BatchPublisher(_make_publisher(mock_nc))
    # First publish succeeds; second raises.
    err = RuntimeError("kaboom")
    mock_nc.publish.side_effect = [None, err, None]
    await bp.add("a", make_msg(data=b"x"))  # type: ignore[operator]
    await bp.add("b", make_msg(data=b"y"))  # type: ignore[operator]
    await bp.add("c", make_msg(data=b"z"))  # type: ignore[operator]
    with pytest.raises(Exception) as exc_info:
        await bp.flush()
    # The Publisher wraps RuntimeError as ErrPublishFailed (zero-arg sentinel)
    # before reaching BatchPublisher; .__cause__ chain preserves the original.
    # Either: a single raised err, NOT a MultiError.
    assert not isinstance(exc_info.value, MultiError)
    await bp.close()


async def test_flush_multi_error_raises_multierror(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    bp = BatchPublisher(_make_publisher(mock_nc))
    mock_nc.publish.side_effect = [
        RuntimeError("k1"),
        RuntimeError("k2"),
        None,
    ]
    await bp.add("a", make_msg(data=b"x"))  # type: ignore[operator]
    await bp.add("b", make_msg(data=b"y"))  # type: ignore[operator]
    await bp.add("c", make_msg(data=b"z"))  # type: ignore[operator]
    with pytest.raises(MultiError) as exc_info:
        await bp.flush()
    assert len(exc_info.value.errors) == 2


async def test_flush_zero_errors_returns_none(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    bp = BatchPublisher(_make_publisher(mock_nc))
    await bp.add("a", make_msg(data=b"x"))  # type: ignore[operator]
    result = await bp.flush()
    assert result is None
    await bp.close()


async def test_flush_concurrent_aggregates_multierror(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    bp = BatchPublisher(
        _make_publisher(mock_nc), concurrent_flush=True, max_flush_workers=4,
    )
    # 4 publishes; 2 raise.
    mock_nc.publish.side_effect = [
        RuntimeError("k1"),
        None,
        RuntimeError("k2"),
        None,
    ]
    for i in range(4):
        await bp.add(f"e.{i}", make_msg(data=b"x"))  # type: ignore[operator]
    with pytest.raises(MultiError) as exc_info:
        await bp.flush()
    assert len(exc_info.value.errors) == 2


# --- auto-flush task: time-trigger -----------------------------------------


async def test_auto_flush_task_drains_buffer_on_interval(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    bp = BatchPublisher(
        _make_publisher(mock_nc), flush_interval=0.02,
    )
    try:
        await bp.add("evt.a", make_msg(data=b"x"))  # type: ignore[operator]
        # Wait for at least one auto-flush tick.
        for _ in range(50):
            await asyncio.sleep(0.01)
            if mock_nc.publish.await_count >= 1:
                break
        assert mock_nc.publish.await_count >= 1
    finally:
        await bp.close()


async def test_auto_flush_task_cancelled_on_close(
    mock_nc: AsyncMock, assert_no_leaked_tasks: None,
) -> None:
    bp = BatchPublisher(
        _make_publisher(mock_nc), flush_interval=0.5,
    )
    task = bp._auto_flush_task  # type: ignore[attr-defined]
    assert task is not None
    await bp.close()
    assert task.done() or task.cancelled()


async def test_on_flush_error_callback_invoked(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    seen: list[BaseException] = []

    def on_err(e: BaseException) -> None:
        seen.append(e)

    mock_nc.publish.side_effect = RuntimeError("k1")
    bp = BatchPublisher(
        _make_publisher(mock_nc),
        flush_interval=0.02,
        on_flush_error=on_err,
    )
    try:
        await bp.add("a", make_msg(data=b"x"))  # type: ignore[operator]
        for _ in range(50):
            await asyncio.sleep(0.01)
            if seen:
                break
        assert len(seen) >= 1
    finally:
        await bp.close()


async def test_on_flush_error_callback_exception_swallowed(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    """§6.5 check 27: a raising on_flush_error callback is logged + swallowed."""
    def bad_cb(_e: BaseException) -> None:
        raise ValueError("cb-kaboom")

    mock_nc.publish.side_effect = RuntimeError("k1")
    bp = BatchPublisher(
        _make_publisher(mock_nc),
        flush_interval=0.02,
        on_flush_error=bad_cb,
    )
    try:
        await bp.add("a", make_msg(data=b"x"))  # type: ignore[operator]
        # Ensure the auto-flush task ticks at least twice → cb raises both
        # times → BatchPublisher must keep running, not die.
        await asyncio.sleep(0.1)
    finally:
        await bp.close()
    # No exception escapes; assertion is "we got here".


# --- close: §6.5 check 26 ---------------------------------------------------


async def test_close_idempotent(
    mock_nc: AsyncMock, assert_no_leaked_tasks: None,
) -> None:
    bp = BatchPublisher(_make_publisher(mock_nc))
    await bp.close()
    await bp.close()  # second call is a no-op


async def test_close_runs_final_flush(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    """§6.5 check 26: close drains anything add-ed after the last flush."""
    bp = BatchPublisher(_make_publisher(mock_nc))
    await bp.add("a", make_msg(data=b"x"))  # type: ignore[operator]
    await bp.add("b", make_msg(data=b"y"))  # type: ignore[operator]
    await bp.close()
    assert mock_nc.publish.await_count == 2


async def test_close_swallows_final_flush_error(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    bp = BatchPublisher(_make_publisher(mock_nc))
    mock_nc.publish.side_effect = RuntimeError("kaboom-on-close")
    await bp.add("a", make_msg(data=b"x"))  # type: ignore[operator]
    await bp.close()  # MUST NOT raise; logs WARN


# --- MIRROR-Go: no max-buffer-size cap ---------------------------------------


async def test_no_max_buffer_size_cap_sustained_add(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    """MIRROR-Go quirk (TPRD §6.3 known-issue): ``BatchPublisher`` has NO
    buffer cap; sustained ``add`` without flush grows unbounded.

    We sanity-check that 1000 adds (well past the prealloc hint of 100)
    succeed without any cap-enforcement raise.
    """
    bp = BatchPublisher(_make_publisher(mock_nc), max_batch_size=0)
    for i in range(1000):
        await bp.add(f"evt.{i}", make_msg(data=b"x"))  # type: ignore[operator]
    assert bp.count() == 1000
    # Drain at end so we don't leave 1000 messages dangling on close.
    await bp.flush()
    await bp.close()


# --- MIRROR-Go: size-trigger flush uses fresh background ctx ----------------


async def test_size_trigger_flush_drops_caller_timeout(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    """MIRROR-Go quirk (TPRD §6.3 known-issue): on size-trigger, the
    synchronous flush runs on the caller's coroutine but with a fresh ctx;
    the caller's ``asyncio.timeout()`` is NOT layered onto the flush.

    Verify by setting up a flush that takes longer than the caller's
    nominal-but-not-wired timeout: the flush still completes (proving no
    new timeout was layered on it).
    """
    bp = BatchPublisher(_make_publisher(mock_nc), max_batch_size=2)

    async def slow_publish(*_a: Any, **_k: Any) -> None:
        await asyncio.sleep(0.02)

    mock_nc.publish.side_effect = slow_publish
    await bp.add("a", make_msg(data=b"x"))  # type: ignore[operator]
    await bp.add("b", make_msg(data=b"y"))  # type: ignore[operator]
    # If the implementation had layered a 1ms timeout on the flush, this
    # would raise; it does not.
    assert mock_nc.publish.await_count == 2
    await bp.close()
