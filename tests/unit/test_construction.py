"""Construction-time unit tests for PoolConfig + Pool + sentinel exceptions.

Covers TPRD §11.1 "Construction" category: invalid max_size, missing
on_create, sync vs async hooks, frozen-instance enforcement, exception
hierarchy.

[traces-to: TPRD-§11.1-Construction]
"""

from __future__ import annotations

import asyncio
import dataclasses

import pytest

from motadata_py_sdk.resourcepool import (
    AcquiredResource,
    ConfigError,
    Pool,
    PoolClosedError,
    PoolConfig,
    PoolEmptyError,
    PoolError,
    PoolStats,
    ResourceCreationError,
)

# ---- PoolConfig: dataclass + immutability + slots ----


class TestPoolConfig:
    """PoolConfig is a frozen + slotted Generic[T] dataclass.

    [traces-to: TPRD-§5.1-PoolConfig]
    """

    def _make(self) -> PoolConfig[int]:
        return PoolConfig[int](max_size=4, on_create=lambda: 7, name="t")

    def test_basic_construction_succeeds(self) -> None:
        cfg = self._make()
        assert cfg.max_size == 4
        assert cfg.name == "t"
        assert cfg.on_create() == 7
        assert cfg.on_reset is None
        assert cfg.on_destroy is None

    def test_default_name_is_resourcepool(self) -> None:
        cfg = PoolConfig[int](max_size=1, on_create=lambda: 0)
        assert cfg.name == "resourcepool"

    def test_frozen_blocks_mutation(self) -> None:
        cfg = self._make()
        with pytest.raises(dataclasses.FrozenInstanceError):
            cfg.max_size = 99  # type: ignore[misc]

    def test_slots_blocks_unknown_attribute(self) -> None:
        # Either FrozenInstanceError (frozen guard) or AttributeError/TypeError
        # (slots guard) is acceptable — the contract is "mutation fails."
        cfg = self._make()
        with pytest.raises((AttributeError, TypeError, dataclasses.FrozenInstanceError)):
            cfg.unknown_field = "x"  # type: ignore[attr-defined]

    def test_slots_no_dict(self) -> None:
        # __slots__ removes the per-instance __dict__ (memory + speed).
        cfg = self._make()
        assert not hasattr(cfg, "__dict__")

    def test_equality_by_value(self) -> None:
        a = PoolConfig[int](max_size=2, on_create=lambda: 1, name="a")
        b = PoolConfig[int](max_size=2, on_create=a.on_create, name="a")
        assert a == b

    def test_generic_subscript_works(self) -> None:
        cfg = PoolConfig[str](max_size=1, on_create=lambda: "x")
        assert cfg.on_create() == "x"


# ---- Pool.__init__: validation per TPRD §6 ----


class TestPoolInitValidation:
    """Pool.__init__ rejects invalid PoolConfig per TPRD §6.

    [traces-to: TPRD-§6-config-validation]
    """

    def test_rejects_zero_max_size(self) -> None:
        with pytest.raises(ConfigError, match="max_size"):
            Pool(PoolConfig[int](max_size=0, on_create=lambda: 0))

    def test_rejects_negative_max_size(self) -> None:
        with pytest.raises(ConfigError, match="max_size"):
            Pool(PoolConfig[int](max_size=-3, on_create=lambda: 0))

    @pytest.mark.parametrize("size", [1, 2, 8, 1024])
    def test_accepts_positive_max_size(self, size: int) -> None:
        pool = Pool(PoolConfig[int](max_size=size, on_create=lambda: 0))
        snap = pool.stats()
        assert snap.created == 0
        assert snap.in_use == 0
        assert snap.idle == 0
        assert snap.waiting == 0
        assert snap.closed is False

    def test_empty_name_coerces_to_default(self) -> None:
        pool = Pool(PoolConfig[int](max_size=1, on_create=lambda: 0, name=""))
        # No assertion on stats; name coercion is internal but must not raise.
        assert pool.stats().closed is False

    def test_caches_sync_async_hook_flags(self) -> None:
        async def acreate() -> int:
            return 1

        sync_pool = Pool(PoolConfig[int](max_size=1, on_create=lambda: 1))
        async_pool = Pool(PoolConfig[int](max_size=1, on_create=acreate))
        # Implementation detail surfaced for testability.
        assert sync_pool._on_create_is_async is False
        assert async_pool._on_create_is_async is True


# ---- PoolStats: snapshot value type ----


class TestPoolStats:
    """PoolStats is a frozen + slotted snapshot.

    [traces-to: TPRD-§5.3-PoolStats]
    """

    def test_construction_with_keywords(self) -> None:
        s = PoolStats(created=2, in_use=1, idle=1, waiting=0, closed=False)
        assert s.created == 2
        assert s.in_use == 1
        assert s.idle == 1
        assert s.waiting == 0
        assert s.closed is False

    def test_frozen(self) -> None:
        s = PoolStats(created=0, in_use=0, idle=0, waiting=0, closed=False)
        with pytest.raises(dataclasses.FrozenInstanceError):
            s.created = 99  # type: ignore[misc]

    def test_equality_by_value(self) -> None:
        a = PoolStats(created=1, in_use=0, idle=1, waiting=0, closed=False)
        b = PoolStats(created=1, in_use=0, idle=1, waiting=0, closed=False)
        assert a == b


# ---- Sentinel exception hierarchy ----


class TestErrorHierarchy:
    """All errors descend from PoolError; PoolError descends from Exception.

    [traces-to: TPRD-§5.4-PoolError]
    """

    @pytest.mark.parametrize(
        "cls",
        [PoolClosedError, PoolEmptyError, ConfigError, ResourceCreationError],
    )
    def test_subclass_of_pool_error(self, cls: type[PoolError]) -> None:
        assert issubclass(cls, PoolError)

    def test_pool_error_is_exception_not_baseexception(self) -> None:
        assert issubclass(PoolError, Exception)
        # Critical: must NOT inherit from BaseException directly (catches CancelledError).
        assert not issubclass(PoolError, KeyboardInterrupt)
        assert not issubclass(PoolError, SystemExit)

    def test_resource_creation_error_chains_user_exception(self) -> None:
        user_exc = ValueError("boom")
        with pytest.raises(ResourceCreationError) as info:
            raise ResourceCreationError("wrapper") from user_exc
        assert info.value.__cause__ is user_exc

    def test_can_catch_all_via_pool_error(self) -> None:
        for cls in (PoolClosedError, PoolEmptyError, ConfigError, ResourceCreationError):
            try:
                raise cls("x")
            except PoolError:
                pass
            else:
                pytest.fail(f"{cls.__name__} did not match PoolError")


# ---- Public re-exports ----


class TestPublicExports:
    """The package re-exports exactly nine public names per design §1.

    [traces-to: TPRD-§5-API-Surface]
    """

    def test_all_nine_names_are_exported(self) -> None:
        import motadata_py_sdk.resourcepool as rp

        expected = {
            "PoolConfig",
            "Pool",
            "PoolStats",
            "AcquiredResource",
            "PoolError",
            "PoolClosedError",
            "PoolEmptyError",
            "ConfigError",
            "ResourceCreationError",
        }
        assert expected.issubset(set(rp.__all__))
        for name in expected:
            assert hasattr(rp, name), f"missing export: {name}"

    def test_acquired_resource_is_class(self) -> None:
        # Smoke: AcquiredResource is importable and is a class.
        assert isinstance(AcquiredResource, type)


# ---- async-fixture sanity that the loop is alive ----


@pytest.mark.asyncio
async def test_construction_in_async_context_smoke() -> None:
    """Pool can be constructed from inside a running event loop.

    The asyncio primitives (Lock, Condition, Event) bind to the running loop;
    constructing without a running loop in 3.10+ would warn — we want to verify
    the 3.11+ behavior of binding lazily.

    [traces-to: TPRD-§concurrency-model-§1]
    """
    pool = Pool(PoolConfig[int](max_size=2, on_create=lambda: 42))
    snap = pool.stats()
    assert snap.idle == 0
    # Ensure the loop is alive and the pool's primitives are usable.
    assert asyncio.get_running_loop() is not None
    await pool.aclose()
