"""``motadata_py_sdk.resourcepool`` — bounded async resource pool.

Public API surface (TPRD §5):

    - :class:`Pool` — the main pool class.
    - :class:`PoolConfig` — frozen + slotted config record.
    - :class:`PoolStats` — frozen snapshot of pool state.
    - :class:`AcquiredResource` — async context manager returned by ``Pool.acquire``.
    - :class:`PoolError` and four sentinel descendants.

Usage::

    import asyncio
    from motadata_py_sdk.resourcepool import Pool, PoolConfig

    async def main() -> None:
        async def make_thing() -> dict[str, int]:
            return {"counter": 0}

        cfg = PoolConfig[dict[str, int]](max_size=4, on_create=make_thing)
        async with Pool(cfg) as pool:
            async with pool.acquire(timeout=1.0) as r:
                r["counter"] += 1

    asyncio.run(main())

[traces-to: TPRD-§5-API-Surface]
[stable-since: v1.0.0]
"""

from __future__ import annotations

from ._acquired import AcquiredResource
from ._config import PoolConfig
from ._errors import (
    ConfigError,
    PoolClosedError,
    PoolEmptyError,
    PoolError,
    ResourceCreationError,
)
from ._pool import Pool
from ._stats import PoolStats

__version__ = "1.0.0"

__all__ = [
    "AcquiredResource",
    "ConfigError",
    "Pool",
    "PoolClosedError",
    "PoolConfig",
    "PoolEmptyError",
    "PoolError",
    "PoolStats",
    "ResourceCreationError",
]
