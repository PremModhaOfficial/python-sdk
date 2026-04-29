# motadata-py-sdk

Async Python SDK for the Motadata platform.

## Status

`v1.0.0` — first release. Ships the `resourcepool` sub-client.

## Install

```bash
pip install motadata-py-sdk
```

Requires Python `>=3.11`. Zero runtime dependencies.

## Quickstart — `resourcepool`

```python
import asyncio
from motadata_py_sdk.resourcepool import Pool, PoolConfig

async def main() -> None:
    counter = {"n": 0}

    async def make_resource() -> int:
        counter["n"] += 1
        return counter["n"]

    config = PoolConfig[int](max_size=4, on_create=make_resource)

    async with Pool(config) as pool:
        async with pool.acquire(timeout=5.0) as resource:
            print(f"got resource #{resource}")

asyncio.run(main())
```

See `docs/USAGE.md` for the full API.

## License

Apache-2.0. See [`LICENSE`](LICENSE).
