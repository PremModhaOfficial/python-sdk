# `motadata_py_sdk.resourcepool` — Usage Guide

A bounded async resource pool for Python 3.11+. Acquire pooled resources via async context manager; release auto-fires on exit; pool drains on close.

## Install

```bash
pip install motadata-py-sdk
```

The package has **zero runtime dependencies** — stdlib only.

## Five-second example

```python
import asyncio
from motadata_py_sdk.resourcepool import Pool, PoolConfig


async def main() -> None:
    async def make_thing() -> dict[str, int]:
        return {"counter": 0}

    cfg = PoolConfig[dict[str, int]](max_size=4, on_create=make_thing)
    async with Pool(cfg) as pool:
        async with pool.acquire(timeout=1.0) as item:
            item["counter"] += 1
            print(item)


asyncio.run(main())
```

## API at a glance

| Symbol | Kind | Purpose |
|---|---|---|
| `PoolConfig` | frozen+slotted dataclass | declare pool config (max_size + hooks + name) |
| `Pool` | class | the pool itself; async context manager |
| `Pool.acquire(*, timeout=None)` | sync method, returns ctx mgr | canonical acquire; `async with` auto-releases |
| `Pool.acquire_resource(*, timeout=None)` | async method, returns T | raw acquire; caller releases manually |
| `Pool.try_acquire()` | sync method, returns T | non-blocking; raises `PoolEmptyError` if at capacity |
| `Pool.release(resource)` | async | return a manually-acquired resource |
| `Pool.aclose(*, timeout=None)` | async | graceful shutdown; idempotent |
| `Pool.stats()` | sync | snapshot of current pool state |
| `AcquiredResource` | class | the ctx mgr returned by `acquire()` |
| `PoolStats` | frozen+slotted dataclass | snapshot |
| `PoolError` family | exceptions | `PoolClosedError`, `PoolEmptyError`, `ConfigError`, `ResourceCreationError` |

## Common patterns

### Bounded resource lifetime via async-with

```python
async with pool.acquire(timeout=5.0) as resource:
    await use(resource)
# Auto-released here, even if the body raised.
```

### Power-user: handing a resource across tasks

```python
async def producer(pool, q):
    r = await pool.acquire_resource(timeout=5.0)
    await q.put(r)

async def consumer(pool, q):
    r = await q.get()
    try:
        await use(r)
    finally:
        await pool.release(r)
```

### Non-blocking probe

```python
try:
    r = pool.try_acquire()
except PoolEmptyError:
    r = await pool.acquire_resource(timeout=1.0)
```

### Hooks (sync OR async)

Both forms work. The pool detects via `inspect.iscoroutinefunction` once at `__init__` and caches the result.

```python
async def make() -> Connection:
    c = Connection()
    await c.open()
    return c

async def reset(c: Connection) -> None:
    await c.rollback()

def destroy(c: Connection) -> None:
    c.close()  # sync close; OK

cfg = PoolConfig[Connection](
    max_size=10,
    on_create=make,
    on_reset=reset,
    on_destroy=destroy,
)
```

### Pool as async context manager

```python
async with Pool(cfg) as pool:
    async with pool.acquire() as r:
        ...
# pool.aclose() runs here — drains everything, calls on_destroy on each idle resource.
```

## Error model

```python
from motadata_py_sdk.resourcepool import (
    PoolError,             # base sentinel
    PoolClosedError,       # operation against aclose'd pool
    PoolEmptyError,        # try_acquire saw no capacity
    ConfigError,           # invalid config OR sync try_acquire with async on_create
    ResourceCreationError, # on_create raised; user exception in __cause__
)
```

Catch `PoolError` for any pool problem; subclass for a specific failure mode.

`asyncio.TimeoutError` and `asyncio.CancelledError` propagate from `acquire(timeout=N)` / `acquire_resource(timeout=N)` per the async stdlib contract — they are NOT pool-specific.

## Concurrency model

The pool is bound to a **single asyncio event loop** — the loop on which `__init__` ran. Cross-loop or cross-thread access is undefined behavior. (asyncio's loop-bound primitives self-enforce via `RuntimeError`.)

Cancellation is fully supported: a coroutine cancelled mid-`acquire()` rolls back any reserved slot before `CancelledError` re-raises. No slot leaks, no waiter zombies.

## Performance characteristics

Typical numbers measured on Python 3.12.3 (Linux, single core):

| Op | p50 latency |
|---|---|
| `acquire` (idle slot) | ~ 18 µs |
| `acquire_resource` (raw) | ~ 12 µs |
| `try_acquire` | ~ 7 µs |
| `release` | ~ 18 µs |
| `stats()` | ~ 1 µs |
| `aclose` (drain 1000) | ~ 3.4 ms |

Allocations per `acquire+release` cycle: ~ 0 (noise floor) thanks to `__slots__` + asyncio internals' Future pooling.

## Security model

Pool callbacks (`on_create`, `on_reset`, `on_destroy`) execute in the caller's process and the caller's event loop with **full caller-process trust**. The pool does not sandbox user code — a malicious or buggy hook can block the loop, mutate process-global state, or access any in-process object. The pool defends against hook *errors* (raises are caught + classified) but not against hook *malice*.

If you need isolation, run hooks under a `subprocess` or a separate event loop you control.

## Non-goals

The pool intentionally does NOT provide:

- distributed / multi-process pool
- thread pool (asyncio coroutines only)
- automatic resource expiry / TTL (caller drives via hooks)
- circuit-breaker, rate limiter, load-shedding (separate concerns)
- dynamic resize after construction
- streaming acquire (single resource per acquire)
- sync `Pool` variant
- Python 3.10 backport (3.11+ for `asyncio.timeout` + `TaskGroup`)
