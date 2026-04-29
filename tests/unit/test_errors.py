"""Unit: exception-class hierarchy structure and inheritance.

Verifies the 5 declared exception types are subclasses of PoolError, which
is itself a subclass of Exception (not BaseException — see error-taxonomy.md).

[traces-to: TPRD-5.4-PoolError]
"""

from __future__ import annotations

import pytest

from motadata_py_sdk.resourcepool import (
    ConfigError,
    PoolClosedError,
    PoolEmptyError,
    PoolError,
    ResourceCreationError,
)


class TestExceptionTaxonomy:
    def test_pool_error_inherits_from_exception(self) -> None:
        assert issubclass(PoolError, Exception)
        # NOT BaseException directly.
        assert PoolError.__mro__[1] is Exception

    @pytest.mark.parametrize(
        "subclass",
        [PoolClosedError, PoolEmptyError, ConfigError, ResourceCreationError],
    )
    def test_subclass_inherits_from_pool_error(self, subclass: type) -> None:
        assert issubclass(subclass, PoolError)

    def test_catching_pool_error_catches_all(self) -> None:
        for exc_class in (
            PoolClosedError,
            PoolEmptyError,
            ConfigError,
            ResourceCreationError,
        ):
            with pytest.raises(PoolError):
                raise exc_class("test")

    def test_distinct_classes(self) -> None:
        # No two of the five sentinel classes are the same.
        classes = {
            PoolError,
            PoolClosedError,
            PoolEmptyError,
            ConfigError,
            ResourceCreationError,
        }
        assert len(classes) == 5

    def test_resource_creation_error_supports_pep_3134_chaining(self) -> None:
        original = RuntimeError("original")

        def _chain() -> None:
            try:
                raise original
            except RuntimeError as e:
                raise ResourceCreationError("wrapper") from e

        with pytest.raises(ResourceCreationError) as excinfo:
            _chain()
        assert excinfo.value.__cause__ is original
