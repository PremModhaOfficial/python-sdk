"""Unit: construction & validation of PoolConfig and Pool.

Covers TPRD §5.1, §5.4 (ConfigError), §6 (config validation).

[traces-to: TPRD-5.1-PoolConfig] [traces-to: TPRD-5.1-Pool]
[traces-to: TPRD-6-CONFIG-VALIDATION]
"""

from __future__ import annotations

from dataclasses import FrozenInstanceError

import pytest

from motadata_py_sdk.resourcepool import (
    ConfigError,
    Pool,
    PoolConfig,
)


def _factory_sync() -> int:
    return 42


async def _factory_async() -> int:
    return 42


class TestPoolConfig:
    def test_construction_minimal(self) -> None:
        cfg = PoolConfig[int](max_size=4, on_create=_factory_sync)
        assert cfg.max_size == 4
        assert cfg.on_create is _factory_sync
        assert cfg.on_reset is None
        assert cfg.on_destroy is None
        assert cfg.name == "resourcepool"

    def test_construction_full(self) -> None:
        def on_reset(_x: int) -> None:
            return None

        def on_destroy(_x: int) -> None:
            return None

        cfg = PoolConfig[int](
            max_size=8,
            on_create=_factory_sync,
            on_reset=on_reset,
            on_destroy=on_destroy,
            name="my-pool",
        )
        assert cfg.max_size == 8
        assert cfg.on_reset is on_reset
        assert cfg.on_destroy is on_destroy
        assert cfg.name == "my-pool"

    def test_frozen(self) -> None:
        cfg = PoolConfig[int](max_size=1, on_create=_factory_sync)
        with pytest.raises(FrozenInstanceError):
            cfg.max_size = 99  # type: ignore[misc]

    def test_frozen_blocks_unknown_attr(self) -> None:
        # @dataclass(frozen=True) ensures attribute writes raise — even for
        # names not declared in the class — because `__setattr__` is
        # overridden to always raise FrozenInstanceError. Note: PoolConfig is
        # NOT slotted (intentional — see _config.py docstring on the
        # Generic[T]+slots CPython bug).
        cfg = PoolConfig[int](max_size=1, on_create=_factory_sync)
        with pytest.raises(FrozenInstanceError):
            cfg.unknown_attr = "boom"  # type: ignore[attr-defined]

    def test_empty_name_coerces_to_default(self) -> None:
        # Per docstring: empty string is coerced to "resourcepool"; never raises.
        # Verified at Pool init time (PoolConfig itself stays the user's value
        # until Pool reads it; an empty name passed to Pool is normalized).
        cfg = PoolConfig[int](max_size=1, on_create=_factory_sync, name="")
        # The dataclass keeps the literal; Pool() does the coercion.
        assert cfg.name == ""


class TestPoolConstruction:
    def test_rejects_zero_max_size(self) -> None:
        cfg = PoolConfig[int](max_size=0, on_create=_factory_sync)
        with pytest.raises(ConfigError):
            Pool(cfg)

    def test_rejects_negative_max_size(self) -> None:
        cfg = PoolConfig[int](max_size=-3, on_create=_factory_sync)
        with pytest.raises(ConfigError):
            Pool(cfg)

    def test_rejects_missing_on_create(self) -> None:
        # mypy will complain at the type level; runtime check is the contract.
        cfg = PoolConfig[int](max_size=1, on_create=None)  # type: ignore[arg-type]
        with pytest.raises(ConfigError):
            Pool(cfg)

    def test_normalizes_empty_name(self) -> None:
        cfg = PoolConfig[int](max_size=1, on_create=_factory_sync, name="")
        pool = Pool(cfg)
        # Name visible via stats() metadata? No — name lives on the pool only.
        # Inspect through the private attribute the design declares.
        assert pool._name == "resourcepool"  # type: ignore[attr-defined]

    def test_async_on_create_detected(self) -> None:
        cfg = PoolConfig[int](max_size=1, on_create=_factory_async)
        pool = Pool(cfg)
        assert pool._async_on_create is True  # type: ignore[attr-defined]

    def test_sync_on_create_detected(self) -> None:
        cfg = PoolConfig[int](max_size=1, on_create=_factory_sync)
        pool = Pool(cfg)
        assert pool._async_on_create is False  # type: ignore[attr-defined]

    def test_initial_stats(self) -> None:
        cfg = PoolConfig[int](max_size=4, on_create=_factory_sync)
        pool = Pool(cfg)
        s = pool.stats()
        assert s.created == 0
        assert s.in_use == 0
        assert s.idle == 0
        assert s.waiting == 0
        assert s.closed is False
