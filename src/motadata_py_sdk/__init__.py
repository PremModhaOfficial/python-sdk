"""motadata_py_sdk — Async Python SDK for the Motadata platform.

This is the top-level namespace package. Sub-clients live as siblings of
:mod:`motadata_py_sdk.resourcepool`. Importing this package does NOT eagerly
load every sub-client; consumers import the sub-package they need.

[traces-to: TPRD-4-PACKAGING]
"""

# Package version is single-sourced from ``pyproject.toml`` ``[project].version``
# and surfaced here for runtime introspection (e.g. logger banners).
__version__ = "1.0.0"

__all__ = ["__version__"]
