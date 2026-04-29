# `motadata_py_sdk.resourcepool` — usage guide

Bounded async resource pool over a caller-supplied resource type `T`.
Pure asyncio, single event loop, zero runtime dependencies.

## Public API surface (v1.0.0)

| Symbol | Kind | Sync/Async | TPRD ref |
|---|---|---|---|
| `Pool[T]` | class | async-context-manager | §5.1 |
| `Pool.acquire(*, timeout=None)` | method | async-context-manager | §5.2 |
| `Pool.acquire_resource(*, timeout=None)` | coroutine | async | §5.2 |
| `Pool.try_acquire()` | method | sync, non-blocking | §5.2 |
| `Pool.release(resource)` | coroutine | async | §5.2 |
| `Pool.aclose(*, timeout=None)` | coroutine | async | §5.2 |
| `Pool.stats()` | method | sync | §5.2 |
| `PoolConfig[T]` | dataclass (frozen) | construction | §5.1 |
| `PoolStats` | dataclass (frozen, slotted) | snapshot value | §5.3 |
| `AcquiredResource[T]` | class | async-context-manager | §5.3 |
| `PoolError` | exception base | — | §5.4 |
| `PoolClosedError`, `PoolEmptyError`, `ConfigError`, `ResourceCreationError` | exception | — | §5.4 |

## Typical patterns

### Pattern 1 — `async with` (recommended)

```python
import asyncio
from motadata_py_sdk.resourcepool import Pool, PoolConfig

async def main() -> None:
    async def factory() -> dict[str, int]:
        return {"counter": 0}

    cfg = PoolConfig[dict[str, int]](max_size=4, on_create=factory)
    async with Pool(cfg) as pool:
        async with pool.acquire(timeout=5.0) as resource:
            resource["counter"] += 1

asyncio.run(main())
```

The double `async with` guarantees:
- The pool's `aclose()` runs even if the body raises.
- The resource is released even if the body raises.

### Pattern 2 — `acquire_resource` + manual `release` (power user)

Use only when the resource lifetime structurally cannot fit inside
`async with` (e.g. resource ownership crosses coroutine boundaries via a
queue). Failing to call `release()` leaks the slot until `aclose()`.

```python
async with Pool(cfg) as pool:
    r = await pool.acquire_resource(timeout=5.0)
    try:
        await use(r)
    finally:
        await pool.release(r)
```

### Pattern 3 — `try_acquire` (sync, non-blocking)

`try_acquire()` is the only synchronous public method. Returns immediately
on success; raises `PoolEmptyError` if no slot is available. Requires the
pool's `on_create` to be synchronous; raises `ConfigError` otherwise.

```python
def make_int() -> int:
    return 42

cfg = PoolConfig[int](max_size=2, on_create=make_int)
pool = Pool(cfg)
try:
    r = pool.try_acquire()
    do_sync_work(r)
finally:
    asyncio.run(pool.release(r))
    asyncio.run(pool.aclose())
```

### Pattern 4 — warm startup (DD-005)

When `on_create` performs slow I/O (DB connection, TLS handshake), a burst
of concurrent `acquire()` calls all serialize through the lock-held
creation path. Pre-warm the pool at startup to avoid the cold-start
contention:

```python
async def warm(pool: Pool[Conn], n: int) -> None:
    """Eagerly fill the pool to size `n`."""
    holders = []
    for _ in range(n):
        holders.append(await pool.acquire_resource(timeout=10.0))
    for r in holders:
        await pool.release(r)
```

## Hooks

`PoolConfig` accepts three optional lifecycle hooks. Each may be sync (`def`)
OR async (`async def`); the pool detects with `inspect.iscoroutinefunction`
and dispatches accordingly.

- `on_create` — REQUIRED. Factory invoked when a slot is filled for the
  first time. If it raises (other than `CancelledError`), the pool wraps
  the exception in `ResourceCreationError` and chains the original via
  `__cause__` (PEP 3134).
- `on_reset` — OPTIONAL. Invoked on `release()` before the resource is
  returned to the idle set. If it raises, the resource is destroyed via
  `on_destroy` and the slot is freed for the next acquirer.
- `on_destroy` — OPTIONAL. Invoked when a resource is permanently
  retired. Failures are logged at `WARN` and otherwise ignored.

## Error model

```
Exception
└── PoolError
    ├── PoolClosedError       # use after aclose()
    ├── PoolEmptyError        # try_acquire() with no slot
    ├── ConfigError           # invalid config OR sync/async mismatch
    └── ResourceCreationError # on_create raised; chained via __cause__
```

`asyncio.CancelledError` is **never** wrapped — it propagates verbatim per
the `python-asyncio-leak-prevention` skill (Rule 1).

## Cancellation safety

A coroutine cancelled while parked inside `acquire()` / `acquire_resource()`
leaves no orphan slot or counter drift. Verified by
`tests/unit/test_cancellation.py::test_cancel_mid_wait_no_leak`.

## Stats

`Pool.stats()` returns an immutable `PoolStats` snapshot:

| Field | Meaning |
|---|---|
| `created` | Total resources ever instantiated by `on_create` (monotonic). |
| `in_use` | Currently checked out (acquired - released). |
| `idle` | Currently sitting in the pool ready for `acquire`. |
| `waiting` | Tasks parked in `acquire` waiting for a slot to free. |
| `closed` | `True` after `aclose()` has fully completed. |

Invariant: `in_use + idle <= max_size` and `in_use <= created`.

## Performance contract

See `runs/sdk-resourcepool-py-pilot-v1/design/perf-budget.md` for the
declared budgets per `§7` symbol. Hot-path budgets:

- `Pool.acquire`: p50 ≤ 50 µs, heap ≤ 1024 B
- `Pool.try_acquire`: p50 ≤ 5 µs, heap = 0 B
- `Pool.release`: p50 ≤ 30 µs, heap ≤ 256 B

## Limitations

- Single event-loop scoped: `Pool` is NOT safe to share across processes
  or across event loops. Construct one pool per loop.
- `try_acquire` requires sync `on_create`; use `acquire_resource` for
  async factories.
- `aclose(timeout=...)` parked acquirers receive `PoolClosedError` (not
  `CancelledError`) — see `Pool.aclose` docstring.
