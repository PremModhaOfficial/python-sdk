"""``Stream`` (TPRD §7.1) — JetStream stream management object.

Wraps the underlying ``nats.js.api.StreamInfo`` returned by ``js.add_stream`` /
``js.update_stream`` / ``js.stream_info``. Exposes subject management +
purge/delete with span scaffolding (slice-9 wires the live tracer).

Concurrency note: TPRD §7.1 calls out that Go's ``Stream.AddSubjects`` /
``RemoveSubjects`` / ``SetSubjects`` are NOT concurrency-safe (``s.raw`` is
reassigned without a lock). We add an :class:`asyncio.Lock` here — Python
concurrency is mainstream and locking is cheap relative to the round-trip
cost of ``js.update_stream``.

[traces-to: TPRD-§7.1-Stream]
[constraint: p50_create <= 8000us | bench/bench_jetstream_stream_create]
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from motadata_py_sdk.events.jetstream._const import (
    SPAN_STREAM_DELETE,
    SPAN_STREAM_PURGE,
)
from motadata_py_sdk.events.jetstream._stream_config import (
    StreamConfig,
    _dedup_preserve_order,
)
from motadata_py_sdk.events.utils import (
    ErrInvalidArgument,
    ErrJetStreamNotEnabled,
)

_LOG = logging.getLogger("motadata_py_sdk.events.jetstream.stream")


class Stream:
    """Live handle on a JetStream stream (TPRD §7.1).

    Concrete construction is via the factory functions
    :func:`create_stream` / :func:`create_or_update_stream` /
    :func:`get_stream` (all ``async``). Direct ctor binds the caller-owned
    ``js`` (``nats.js.JetStreamContext``) plus the validated
    :class:`StreamConfig`; callers normally do not invoke it.

    Subject mutations (``add_subjects`` / ``remove_subjects`` /
    ``set_subjects``) are serialized with an internal :class:`asyncio.Lock`
    — Python tightens the Go SDK's documented single-writer requirement
    (TPRD §7.1 known-issue) into an enforced invariant.

    [traces-to: TPRD-§7.1-Stream]
    """

    __slots__ = ("_cfg", "_js", "_lock", "_subjects")

    def __init__(self, js: Any, cfg: StreamConfig) -> None:
        """Bind ``js`` (caller-owned ``nats.js.JetStreamContext``) + ``cfg``.

        ``js`` may be ``None``; the factory functions reject that case
        before calling here, but defensive callers can build a Stream
        synchronously and rely on the per-method ``ErrJetStreamNotEnabled``
        guards.

        [traces-to: TPRD-§7.1-Stream-init]
        """
        self._js = js
        self._cfg = cfg
        # Snapshot subjects into an owned list; mutations operate on this
        # buffer + push to JetStream via ``update_stream``.
        self._subjects: list[str] = list(cfg.subjects)
        self._lock = asyncio.Lock()

    def name(self) -> str:
        """Return the stream's configured name (cheap accessor)."""
        return self._cfg.name

    async def info(self) -> Any:
        """Return live ``nats.js.api.StreamInfo`` (TPRD §7.1).

        Mirror Go: emits NO span and NO log.

        [traces-to: TPRD-§7.1-Stream-info]
        """
        js = self._require_js()
        return await js.stream_info(self._cfg.name)

    async def purge(self) -> None:
        """Purge the stream of all messages (TPRD §7.1).

        Span :data:`SPAN_STREAM_PURGE` (slice-9 will wire the tracer).
        INFO log "stream purged" with ``stream``.

        [traces-to: TPRD-§7.1-Stream-purge]
        """
        # SPAN scaffold: name + attrs reserved for slice-9 wiring (TPRD §15.28).
        _ = SPAN_STREAM_PURGE  # name reserved; no-op until slice-9.
        js = self._require_js()
        await js.purge_stream(self._cfg.name)
        _LOG.info("stream purged", extra={"stream": self._cfg.name})

    async def delete(self) -> None:
        """Delete the stream server-side (TPRD §7.1).

        Span :data:`SPAN_STREAM_DELETE`. INFO log "stream deleted".

        [traces-to: TPRD-§7.1-Stream-delete]
        """
        _ = SPAN_STREAM_DELETE  # span name reserved for slice-9.
        js = self._require_js()
        await js.delete_stream(self._cfg.name)
        _LOG.info("stream deleted", extra={"stream": self._cfg.name})

    async def subjects(self) -> list[str]:
        """Return a defensive copy of the stream's current subject list.

        [traces-to: TPRD-§7.1-Stream-subjects]
        """
        async with self._lock:
            return list(self._subjects)

    async def add_subjects(self, *subjects: str) -> None:
        """Add ``subjects`` to the stream; idempotent (dedups).

        Empty arg list → no-op. Duplicates against the existing list are
        silently dropped.

        [traces-to: TPRD-§7.1-Stream-add-subjects]
        """
        if not subjects:
            return
        js = self._require_js()
        async with self._lock:
            merged = _dedup_preserve_order([*self._subjects, *subjects])
            if merged == self._subjects:
                return
            await self._update_subjects_locked(js, merged)

    async def remove_subjects(self, *subjects: str) -> None:
        """Remove ``subjects`` from the stream.

        Empty arg list → :class:`ErrInvalidArgument` with details
        ``{"reason": "no subjects provided"}``. Removing all remaining
        subjects → :class:`ErrInvalidArgument` with details
        ``{"reason": "cannot remove all subjects"}``.

        [traces-to: TPRD-§7.1-Stream-remove-subjects]
        """
        if not subjects:
            err = ErrInvalidArgument()
            err.details = {"reason": "no subjects provided"}  # type: ignore[attr-defined]
            raise err
        js = self._require_js()
        to_remove = set(subjects)
        async with self._lock:
            kept = [s for s in self._subjects if s not in to_remove]
            if not kept:
                err = ErrInvalidArgument()
                err.details = {"reason": "cannot remove all subjects"}  # type: ignore[attr-defined]
                raise err
            if kept == self._subjects:
                return
            await self._update_subjects_locked(js, kept)

    async def set_subjects(self, subjects: list[str]) -> None:
        """Replace the stream's subjects with ``subjects``.

        Empty list → :class:`ErrInvalidArgument` with details
        ``{"reason": "at least one subject is required"}``.

        [traces-to: TPRD-§7.1-Stream-set-subjects]
        """
        if not subjects:
            err = ErrInvalidArgument()
            err.details = {"reason": "at least one subject is required"}  # type: ignore[attr-defined]
            raise err
        js = self._require_js()
        async with self._lock:
            new = _dedup_preserve_order(list(subjects))
            if new == self._subjects:
                return
            await self._update_subjects_locked(js, new)

    # --- internal helpers --------------------------------------------------

    def _require_js(self) -> Any:
        if self._js is None:
            raise ErrJetStreamNotEnabled()
        return self._js

    async def _update_subjects_locked(self, js: Any, new_subjects: list[str]) -> None:
        # The async with self._lock context wraps every caller; we re-snapshot
        # the new list onto the local cfg by direct field assignment via
        # object.__setattr__ (cfg is frozen).
        object.__setattr__(self._cfg, "subjects", list(new_subjects))
        self._subjects = list(new_subjects)
        await js.update_stream(self._cfg)


__all__ = ["Stream"]
