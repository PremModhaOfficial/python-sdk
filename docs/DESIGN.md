# `motadata_py_sdk.resourcepool` — Design Notes

Reference companion to the API guide. Captures decisions + rationale for future maintainers.

## Module layout

```
src/motadata_py_sdk/resourcepool/
├── __init__.py     # public re-exports (9 names)
├── _config.py      # PoolConfig dataclass + hook type aliases
├── _stats.py       # PoolStats snapshot dataclass
├── _errors.py      # PoolError + 4 sentinel descendants
├── _acquired.py    # AcquiredResource async ctx mgr
└── _pool.py        # Pool[T] main class
```

Internals are leading-underscore. Convention-devil enforces.

## Data structures

| Concern | Choice | Why |
|---|---|---|
| Idle slot storage | `collections.deque[T]` | O(1) push + pop; LIFO via `pop()` keeps caches warm |
| Wait-for-slot signaling | `asyncio.Condition(lock)` | single critical-section primitive; `wait_for(predicate)` matches the multi-condition wait |
| Outstanding-task tracking | `set[asyncio.Task]` + `add_done_callback(set.discard)` | O(1) add/remove; auto-cleanup on task done |
| Counters | plain `int` | GIL serializes; no atomic-int needed under single-loop |
| Sync primitive | `asyncio.Lock` | the only async-protected critical section; held briefly |
| Close completion | `asyncio.Event` | observers can `await pool._close_event.wait()` (introspection only) |

## Algorithm sketch

### `acquire`

```
if closed: raise PoolClosedError
acquire timeout context (asyncio.timeout or nullcontext)
  acquire lock
    waiting += 1
    wait_for(predicate := idle OR can_create OR closed)
    if closed: raise PoolClosedError
    if idle: pop -> return (fast path)
    else: created += 1; reserved = True (slow path; release lock for hook call)
    waiting -= 1
  release lock
  try: resource = await on_create()  # outside lock
  except BaseException: roll back created, notify(1), re-raise
  acquire lock; in_use += 1; release lock
  return resource
```

### `release`

```
if closed: invoke on_destroy(r); decrement in_use, created; raise PoolClosedError
if on_reset:
  try: await on_reset(r)
  except: invoke on_destroy(r); decrement in_use, created; notify(1); return silently
acquire lock; idle.append(r); in_use -= 1; notify(1); release lock
```

### `aclose` (idempotent)

```
acquire lock
  if closed: return  # idempotent
  closed = True
  notify_all (wake every parked waiter; they re-check predicate, see closed, raise)
release lock
if in_use > 0 or _outstanding:
  spawn wait_task = _wait_for_drain (waits for in_use -> 0)
  if timeout: await wait_for(shield(wait_task), timeout)
              on TimeoutError: cancel each _outstanding task; gather them
  else: await wait_task
drain idle: invoke on_destroy on each; decrement created
set _close_event
```

## Cancellation correctness

The `except BaseException` handler in `_acquire_with_timeout` catches the `asyncio.CancelledError` (a `BaseException` since 3.8) thrown by the timeout context or external cancel. It rolls back `created -= 1` AND calls `notify(n=1)` to wake another waiter (because the rolled-back creation slot is again available). Then re-raises.

The `try/finally` around `waiting += 1` decrements unconditionally, so even cancellation between increment and the wait_for call leaves `waiting` correct.

## Hook detection

`inspect.iscoroutinefunction` is called ONCE per hook at `__init__`; the result is stored as a bool in `__slots__`. Hot-path dispatch is one bool branch + a call (no per-call introspection).

Documented footgun (`patterns.md` §4): a sync `lambda` returning a coroutine is detected as sync; the returned coroutine is treated as the resource. Tested in `test_lambda_returning_coroutine_is_treated_as_sync_documented_footgun`. The mitigation is to declare the hook as `async def`.

## `__slots__`

| Class | `__slots__`? | Field count |
|---|---|---|
| `PoolConfig` | YES (via dataclass `slots=True`) | 5 |
| `PoolStats` | YES (via dataclass `slots=True`) | 5 |
| `Pool` | YES (explicit `__slots__` tuple) | 13 |
| `AcquiredResource` | YES (explicit `__slots__` tuple) | 3 |
| `PoolError` family | NO | n/a |

13 slots on `Pool` is on the high side (design-devil DD-001 noted this); each slot's role is documented in the source. A future v2 with more state should consider extracting `_PoolState` and `_PoolSync` substructs.

## Error model

```
Exception
└── PoolError
    ├── PoolClosedError
    ├── PoolEmptyError
    ├── ConfigError
    └── ResourceCreationError
```

`PoolError` inherits from `Exception` (not `BaseException`) so caller `except Exception:` clauses work, but `except BaseException:` semantics for `CancelledError` are preserved. Tested in `test_pool_error_does_not_inherit_base_exception_so_cancel_unswallowed`.

`ResourceCreationError` is raised via `raise ResourceCreationError(...) from user_exc` so the original is on `__cause__`.

## Marker rules (CLAUDE.md rule 29)

Every pipeline-authored symbol carries `# [traces-to: TPRD-§<n>-<symbol>]` plus `# [stable-since: v1.0.0]`. Constraint markers on hot paths mention the named bench file:

| Symbol | Constraint |
|---|---|
| `Pool._acquire_with_timeout` | `O(1) amortized acquire` + bench `bench_scaling.py::bench_acquire_release_cycle_sweep` |
| `Pool.release` | `O(1) amortized release` + same bench |
| `Pool.try_acquire` | `latency p50 ≤5µs` + bench `bench_acquire.py::bench_try_acquire` |
| `Pool.acquire` | `alloc ≤4 per acquire` + bench `bench_acquire.py::bench_acquire_happy_path` |
| `Pool.aclose` | `wallclock ≤100ms drain 1000` + bench `bench_aclose.py::bench_aclose_drain_1000` |

No `[perf-exception:]` markers in v1.0.0 — `design/perf-exceptions.md` is intentionally empty.

## Tests

| Suite | Files | Count |
|---|---|---|
| Unit | `tests/unit/test_{construction,acquire_release,cancellation,timeout,aclose,hook_panic}.py` | 60 |
| Integration | `tests/integration/test_{contention,chaos}.py` | 4 |
| Leak | `tests/leak/test_no_leaked_tasks.py` | 5 |
| Bench (smoke) | `tests/bench/{bench_acquire,bench_acquire_contention,bench_aclose,bench_scaling}.py` (smoke fns) | 12 |
| Bench (wallclock) | same files (`bench_*` fns) | 7 separate run via `--benchmark-only` |

Coverage on the package: **92.33%** (gate ≥ 90%).

## Toolchain (TPRD §4 / `python.json`)

| Step | Command |
|---|---|
| build | `python -m build` |
| test | `pytest -x --no-header` |
| lint | `ruff check .` |
| vet | `mypy --strict .` |
| fmt | `ruff format --check .` |
| coverage | `pytest --cov=src/motadata_py_sdk/resourcepool --cov-fail-under=90` |
| bench | `pytest --benchmark-only --benchmark-json=bench.json` |
| supply chain | `pip-audit && safety scan` |
| leak | `pytest tests/leak --asyncio-mode=auto` |

Runtime deps: zero. Dev deps confined to `[project.optional-dependencies] dev`.

## Non-goals (TPRD §3 — written contracts)

The pilot intentionally does NOT include: distributed pool, thread pool, OTel wiring, dynamic resize, TTL/expiry, load-shedding, circuit breaker, rate limiting, Python 3.10 backport, sync `Pool` variant, sync-callable hook coercion via `to_thread`, streaming acquire, integration with the Go target SDK.

## References

- TPRD: `runs/sdk-resourcepool-py-pilot-v1/tprd.md`
- API design: `runs/sdk-resourcepool-py-pilot-v1/design/api-design.md`
- Algorithm: `runs/sdk-resourcepool-py-pilot-v1/design/algorithm.md`
- Concurrency: `runs/sdk-resourcepool-py-pilot-v1/design/concurrency-model.md`
- Patterns: `runs/sdk-resourcepool-py-pilot-v1/design/patterns.md`
- Perf budget: `runs/sdk-resourcepool-py-pilot-v1/design/perf-budget.md`
- Profile audit: `runs/sdk-resourcepool-py-pilot-v1/impl/profile/profile-audit.md`
