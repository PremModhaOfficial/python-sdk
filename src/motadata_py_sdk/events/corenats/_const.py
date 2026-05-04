"""Module-scoped constants for ``events.corenats`` (TPRD §6.1).

Mirror of Go file-scoped constants. Byte-exact values. ANY edit here is a
behavioral wire-break observable to callers; treat as SemVer major.

[traces-to: TPRD-§6.1]
"""

from __future__ import annotations

from typing import Final

# Default timeout for ``Publisher.request`` when caller supplies no deadline.
# Mirror Go: ``30 * time.Second`` (TPRD §6.1).
DEFAULT_REQUEST_TIMEOUT: Final[float] = 30.0
"""[traces-to: TPRD-§6.1]"""

# Default timeout for ``Publisher.close``'s underlying ``nc.flush(timeout)``.
# Mirror Go: ``5 * time.Second`` (TPRD §6.1).
DEFAULT_FLUSH_TIMEOUT: Final[float] = 5.0
"""[traces-to: TPRD-§6.1]"""

# Default upper bound on concurrent ``BatchPublisher`` flush workers when
# ``concurrent_flush=True``. Mirrors Go's 64-worker buffered-work-channel cap.
# (TPRD §6.1, §6.3 ``max_flush_workers``.)
DEFAULT_MAX_CONCURRENT_FLUSH: Final[int] = 64
"""[traces-to: TPRD-§6.1]"""

# OTel attribute name reused across publisher + subscriber spans. Pulled into
# a constant so wire-attribute audits (G110, OTel conformance) can grep.
# Mirror Go: ``"messaging.destination"`` (TPRD §6.1).
ATTR_MESSAGING_DESTINATION: Final[str] = "messaging.destination"
"""[traces-to: TPRD-§6.1]"""

# Buffer pre-allocation hint for ``BatchPublisher`` (mirror Go ``make([]…, 0, 100)``).
# Sets the *initial* list capacity; the buffer grows past this without bound
# (mirror Go MIRROR item: no max-buffer cap; sustained ``add`` without flush
# can OOM — TPRD §15 MIRROR / scope.md known-issues).
_BATCH_PREALLOC: Final[int] = 100
"""[traces-to: TPRD-§6.3-prealloc-100]"""


__all__ = [
    "ATTR_MESSAGING_DESTINATION",
    "DEFAULT_FLUSH_TIMEOUT",
    "DEFAULT_MAX_CONCURRENT_FLUSH",
    "DEFAULT_REQUEST_TIMEOUT",
]
