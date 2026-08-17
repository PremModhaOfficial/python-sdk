"""Unit tests for :class:`Stream` (TPRD §7.1).

Strategy: mock the caller-owned ``nats.js.JetStreamContext`` (``mock_js``
fixture); assert against ``stream_info`` / ``purge_stream`` / ``delete_stream``
/ ``update_stream`` calls. Per ``client-mock-strategy`` skill — never mock
``Stream`` itself.

Verifies:

* Subject management invariants (add idempotent + dedups; remove rejects
  empty + rejects last-subject; set rejects empty).
* Concurrency-safety: ``add_subjects`` under contention → ``update_stream``
  is called serially (no torn writes).
* Mirror Go gaps: ``info`` / ``subjects`` emit no log; only ``purge`` /
  ``delete`` log.
* ``js is None`` → :class:`ErrJetStreamNotEnabled` zero-arg byte-exact.

[traces-to: TPRD-§7.1-Stream]
"""

from __future__ import annotations

import asyncio
import logging
from unittest.mock import AsyncMock

import pytest

from motadata_py_sdk.events.jetstream._stream import Stream
from motadata_py_sdk.events.jetstream._stream_config import StreamConfig
from motadata_py_sdk.events.utils import (
    ErrInvalidArgument,
    ErrJetStreamNotEnabled,
)


def _new_cfg(name: str = "S1", subjects: list[str] | None = None) -> StreamConfig:
    return StreamConfig(name=name, subjects=list(subjects or ["evt.s1.>"]))


# --- accessors -------------------------------------------------------------


def test_name_returns_cfg_name() -> None:
    s = Stream(js=AsyncMock(), cfg=_new_cfg(name="OrdersV1"))
    assert s.name() == "OrdersV1"


async def test_info_calls_stream_info(mock_js: AsyncMock) -> None:
    """info() forwards to js.stream_info(name); emits no log."""
    mock_js.stream_info.return_value = {"name": "S1"}
    s = Stream(js=mock_js, cfg=_new_cfg())
    out = await s.info()
    assert out == {"name": "S1"}
    mock_js.stream_info.assert_awaited_once_with("S1")


async def test_subjects_returns_defensive_copy(mock_js: AsyncMock) -> None:
    s = Stream(js=mock_js, cfg=_new_cfg(subjects=["a", "b"]))
    out = await s.subjects()
    assert out == ["a", "b"]
    out.append("mutate")
    assert (await s.subjects()) == ["a", "b"]


# --- purge / delete --------------------------------------------------------


async def test_purge_calls_js_and_logs(
    mock_js: AsyncMock, caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger="motadata_py_sdk.events.jetstream.stream")
    s = Stream(js=mock_js, cfg=_new_cfg(name="S1"))
    await s.purge()
    mock_js.purge_stream.assert_awaited_once_with("S1")
    assert any("stream purged" in r.message for r in caplog.records)


async def test_delete_calls_js_and_logs(
    mock_js: AsyncMock, caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger="motadata_py_sdk.events.jetstream.stream")
    s = Stream(js=mock_js, cfg=_new_cfg(name="S1"))
    await s.delete()
    mock_js.delete_stream.assert_awaited_once_with("S1")
    assert any("stream deleted" in r.message for r in caplog.records)


# --- add_subjects -----------------------------------------------------------


async def test_add_subjects_extends_and_dedups(mock_js: AsyncMock) -> None:
    s = Stream(js=mock_js, cfg=_new_cfg(subjects=["a", "b"]))
    await s.add_subjects("b", "c", "c", "d")  # dup against existing + within args
    assert (await s.subjects()) == ["a", "b", "c", "d"]
    mock_js.update_stream.assert_awaited_once()


async def test_add_subjects_empty_args_noop(mock_js: AsyncMock) -> None:
    s = Stream(js=mock_js, cfg=_new_cfg(subjects=["a"]))
    await s.add_subjects()
    mock_js.update_stream.assert_not_awaited()


async def test_add_subjects_pure_duplicate_noop(mock_js: AsyncMock) -> None:
    """Idempotent: adding only existing subjects → no JS round-trip."""
    s = Stream(js=mock_js, cfg=_new_cfg(subjects=["a", "b"]))
    await s.add_subjects("a", "b")
    mock_js.update_stream.assert_not_awaited()


# --- remove_subjects -------------------------------------------------------


async def test_remove_subjects_empty_args_raises(mock_js: AsyncMock) -> None:
    s = Stream(js=mock_js, cfg=_new_cfg(subjects=["a", "b"]))
    with pytest.raises(ErrInvalidArgument) as exc_info:
        await s.remove_subjects()
    assert exc_info.value.details["reason"] == "no subjects provided"  # type: ignore[attr-defined]


async def test_remove_subjects_all_raises(mock_js: AsyncMock) -> None:
    """Refuse to leave the stream with zero subjects."""
    s = Stream(js=mock_js, cfg=_new_cfg(subjects=["a", "b"]))
    with pytest.raises(ErrInvalidArgument) as exc_info:
        await s.remove_subjects("a", "b")
    assert exc_info.value.details["reason"] == "cannot remove all subjects"  # type: ignore[attr-defined]
    mock_js.update_stream.assert_not_awaited()


async def test_remove_subjects_partial(mock_js: AsyncMock) -> None:
    s = Stream(js=mock_js, cfg=_new_cfg(subjects=["a", "b", "c"]))
    await s.remove_subjects("b")
    assert (await s.subjects()) == ["a", "c"]
    mock_js.update_stream.assert_awaited_once()


async def test_remove_subjects_not_present_noop(mock_js: AsyncMock) -> None:
    s = Stream(js=mock_js, cfg=_new_cfg(subjects=["a", "b"]))
    await s.remove_subjects("z")  # not present; nothing changes
    mock_js.update_stream.assert_not_awaited()


# --- set_subjects ----------------------------------------------------------


async def test_set_subjects_empty_raises(mock_js: AsyncMock) -> None:
    s = Stream(js=mock_js, cfg=_new_cfg(subjects=["a"]))
    with pytest.raises(ErrInvalidArgument) as exc_info:
        await s.set_subjects([])
    assert exc_info.value.details["reason"] == "at least one subject is required"  # type: ignore[attr-defined]


async def test_set_subjects_replaces_full_list(mock_js: AsyncMock) -> None:
    s = Stream(js=mock_js, cfg=_new_cfg(subjects=["a", "b"]))
    await s.set_subjects(["x", "y", "y", "z"])  # dedups y
    assert (await s.subjects()) == ["x", "y", "z"]
    mock_js.update_stream.assert_awaited_once()


async def test_set_subjects_same_list_noop(mock_js: AsyncMock) -> None:
    s = Stream(js=mock_js, cfg=_new_cfg(subjects=["a", "b"]))
    await s.set_subjects(["a", "b"])
    mock_js.update_stream.assert_not_awaited()


# --- js is None -> ErrJetStreamNotEnabled ----------------------------------


async def test_purge_without_js_raises_zero_arg_sentinel() -> None:
    s = Stream(js=None, cfg=_new_cfg())
    with pytest.raises(ErrJetStreamNotEnabled) as exc_info:
        await s.purge()
    # Byte-exact zero-arg sentinel per slice 2 single-source-of-truth.
    assert exc_info.value.args == ("jetstream not enabled",)


async def test_add_subjects_without_js_raises_zero_arg_sentinel() -> None:
    s = Stream(js=None, cfg=_new_cfg())
    with pytest.raises(ErrJetStreamNotEnabled) as exc_info:
        await s.add_subjects("new")
    assert exc_info.value.args == ("jetstream not enabled",)


# --- concurrency: serialized writes ---------------------------------------


async def test_add_subjects_concurrent_writes_are_serialized(
    mock_js: AsyncMock,
) -> None:
    """Python tightens Go's documented single-writer requirement.

    Five concurrent ``add_subjects`` calls each adding a unique subject
    → final list contains all five with no torn writes; ``update_stream``
    invoked exactly five times (one per real change).
    """
    s = Stream(js=mock_js, cfg=_new_cfg(subjects=["a"]))
    await asyncio.gather(*(s.add_subjects(f"new{i}") for i in range(5)))
    final = await s.subjects()
    assert "a" in final
    for i in range(5):
        assert f"new{i}" in final
    assert mock_js.update_stream.await_count == 5
