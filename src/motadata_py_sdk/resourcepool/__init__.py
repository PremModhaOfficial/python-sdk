"""Bounded async resource pool for ``motadata_py_sdk``.

Public API surface — every name in :data:`__all__` is part of the v1.0.0
contract. Implementation modules are private (``_pool``, ``_config``, ...)
and not part of the API surface.

Quickstart::

    import asyncio
    from motadata_py_sdk.resourcepool import Pool, PoolConfig

    async def main() -> None:
        async def make_resource() -> int:
            return 1

        cfg = PoolConfig[int](max_size=4, on_create=make_resource)
        async with Pool(cfg) as pool:
            async with pool.acquire(timeout=5.0) as r:
                print(r)

    asyncio.run(main())

See ``docs/USAGE.md`` for the full API and ``docs/DESIGN.md`` for internals.

[traces-to: TPRD-7-API-SURFACE]
"""

from motadata_py_sdk.resourcepool._acquired import AcquiredResource
from motadata_py_sdk.resourcepool._config import PoolConfig
from motadata_py_sdk.resourcepool._errors import (
    ConfigError,
    PoolClosedError,
    PoolEmptyError,
    PoolError,
    ResourceCreationError,
)
from motadata_py_sdk.resourcepool._pool import Pool
from motadata_py_sdk.resourcepool._stats import PoolStats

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
