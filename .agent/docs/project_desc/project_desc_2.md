**PulseStream Engine (`pulsestream-engine`)** is a distributed discussion and comments backend engineered in Python 3.12 and FastAPI to implement production distributed-systems patterns from first principles—Snowflake IDs, consistent hashing, quorum consensus, $O(\log N)$ cursor pagination, primary/replica routing, and cache-aside coordination—now transitioning from an in-memory architecture into a persistent, multi-node **PostgreSQL + Redis** backend built to power a live public frontend UI.

---

## 1. Architectural Evolution & Layer Boundaries

The codebase enforces a strict **Three-Tier MVC + Data Access Layer (DAL)** architecture so storage and caching backends can be swapped from in-memory structures to PostgreSQL and Redis without rewriting HTTP routes or business rules.

```text
Layer 1: Presentation (HTTP / WS / GraphQL)
  └── src/main.py + src/routers/comments.py
      Validates payloads (Pydantic v2), enforces query bounds, injects dependencies,
      translates domain errors to HTTP status codes, attaches diagnostic headers.

Layer 2: Application / Business Logic
  └── src/controllers/comments.py (CommentController)
      Coordinates ID minting, pagination math, cache-first lookup, versioned
      invalidation, secondary indexing, and thread-safe state transitions.

Layer 3: Data Access & Distributed Primitives
  ├── src/dal/router.py (DatabaseRouter, CacheAsideCoordinator)
  │   Owns read/write splitting, failover topology, health state, and TTL caching.
  └── src/distributed/ (SnowflakeGenerator, ConsistentHashRing, QuorumCluster)
      Owns globally unique ordered IDs, shard placement, and consistency modeling.

```

---

## 2. Granular Component-by-Component Breakdown

### 2.1 Distributed Core (`src/distributed/` — Sprint 1, Complete)

* **64-bit Snowflake ID Generator (`snowflake.py`)**
* **Purpose:** Replaces centralized database auto-increment counters (which create single-node write bottlenecks and break horizontal sharding) with decentralized, chronologically sortable 64-bit integers.
* **Bit structure:** Combines a custom-epoch millisecond timestamp (high bits, guaranteeing chronological sort order), a 10-bit `node_id` (`0..1023`, preventing cross-server collisions), and a per-millisecond sequence counter (allowing thousands of unique IDs per millisecond per node).
* **Current integration:** `CommentController` calls `self.id_gen.next_id()` on every `create_comment` and `create_reply`, and extracts `created_at_ms` via `self.id_gen.decode(comment_id)["Timestamp"]`.


* **Consistent Hash Ring (`ConsistentHashRing`)**
* **Purpose:** Maps partition keys (such as `post_id`) across storage shards on a 128-bit MD5 ring using virtual nodes (`vnodes`) so adding or removing a shard remaps only $\approx \frac{1}{N}$ of keys instead of rehashing the entire dataset.


* **Quorum Consensus Simulator (`QuorumCluster`)**
* **Purpose:** Models replication factor $N$, write quorum $W$, and read quorum $R$, verifying strong consistency when $R + W > N$ (guaranteed read/write overlap) versus eventually consistent AP tuning when $R + W \le N$.



---

### 2.2 Data Access Layer (`src/dal/router.py` — Sprint 3)

#### `DatabaseRouter`

Manages database node topology, read/write routing, health tracking, and failover state under a single `threading.Lock` (`self._lock`).

* **Internal State:**
* `primary: str` — Active read-write leader DSN.
* `standby: str | None` — Warm failover candidate (never equal to `primary` or in `replicas`).
* `replicas: list[str]` — Read-only followers.
* `down_replicas: set[str]` — Temporarily unhealthy replicas skipped during routing.
* `primary_down: bool` — Tracks leader outage.
* `fallback_to_primary: bool` — Whether eventual reads can fall back to `primary` when zero healthy replicas exist.
* `_rr_index: int` — Monotonic round-robin cursor across healthy replicas.
* `stats: dict[str, int]` — Tracks `writes`, `strong_reads`, `replica_reads`, `fallback_reads`, and `failovers`.


* **Exact Routing Decision Tree (`get_connection(operation, strong_consistency)`):**
1. Reject any `operation` not in `("READ", "WRITE")` with `ValueError`.
2. Acquire `self._lock`.
3. **If `WRITE` or (`READ` and `strong_consistency=True`):**
* If `self.primary_down` is `True`, raise `RuntimeError` (planned upgrade: `DatabaseUnavailableError` subclassing `RuntimeError`).
* Increment `writes` or `strong_reads` and return `self.primary`.


4. **If eventual `READ` (`strong_consistency=False`):**
* Build `healthy = [r for r in self.replicas if r not in self.down_replicas and r != self.primary]`.
* If `healthy` is non-empty, pick `healthy[self._rr_index % len(healthy)]`, increment `_rr_index` and `replica_reads`, and return it.
* Else if `fallback_to_primary and not self.primary_down`, increment `fallback_reads` and return `self.primary`.
* Else raise `RuntimeError("All database nodes are down")`.




* **Failover & Split-Brain Safety Methods:**
* `failover_to_standby()`: If `standby is None`, sets `primary_down = True` and raises. Otherwise promotes `standby` to `primary`, clears `standby = None`, sets `primary_down = False`, strips the promoted node from `replicas` and `down_replicas`, and increments `failovers`.
* `set_standby(dsn)`: Rejects blank strings or promoting the active `primary`; removes the standby from `replicas`/`down_replicas` so a node cannot hold two roles at once.
* `rejoin_as_replica(dsn, mark_down=False)`: Safely re-attaches a recovered old primary as a read replica (refuses to demote the active `primary`; clears `standby` if matching).
* `add_replica` / `mark_replica_down` / `heal_replica`: Enforces valid state transitions (e.g., rejects marking an unknown or already-down replica down).



#### `CacheAsideCoordinator`

Thread-safe in-memory TTL cache implementing the cache-aside pattern.

* **Internal State:**
* `_store: dict[str, tuple[Any, float]]` — Maps `key -> (value, expires_at)`.
* `_lock: threading.Lock` — Protects `_store`, `hits`, and `misses`.
* `default_ttl: float` — Must be $> 0$.
* `hits: int`, `misses: int`, and `@property hit_ratio`.


* **Critical Implementation Mechanics:**
* **Why `with self._lock:` (fixed from `while self._lock:`):** A `Lock` object is always truthy in Python; `while` created an infinite loop without ever acquiring/releasing the mutex. `with` guarantees lock acquisition on entry and release on exit even if an exception fires.
* **Why `time.monotonic()` instead of `time.time()`:** Wall clocks jump backward or forward during NTP syncs and DST transitions; `time.monotonic()` only ever moves forward, preventing negative or infinite TTL glitches.
* **Lock-free `loader_fn()` execution in `get_or_set()`:**
1. Acquire `_lock` $\rightarrow$ look up `entry = self._store.get(key)`.
2. If `entry` exists and `not _is_expired(expires_at)`: increment `hits`, extend `expires_at` (**sliding TTL**), release lock, and return `value`.
3. If expired: pop key. Increment `misses` and **release `_lock`**.
4. Execute `value = loader_fn()` **outside the lock** so a slow database read does not freeze all other threads hitting cached keys.
5. Re-acquire `_lock` $\rightarrow$ write `(value, time.monotonic() + effective_ttl)` $\rightarrow$ return `value`.


* **Why caching `None` does not break hit/miss tracking:** Because values are wrapped in a tuple `(value, expires_at)`, a missing key yields `self._store.get(key) is None`, while a cached `None` yields `(None, expires_at) is not None`.
* **Fixed `invalidate_prefix(prefix)`:** Previously mutated `_store` while popping *every* key in `_store.keys()`. Now builds `matching_keys = [k for k in self._store if k.startswith(prefix)]` and pops only `matching_keys`.
* **Added `set(key, value, ttl=None)`:** Direct cache write used by `strong_consistency=True` refreshes.


* **Known Concurrency Caveats (Important to Understand Cold):**
1. **Cache Stampede (Thundering Herd):** When a hot key expires, 100 concurrent requests can all miss simultaneously and execute `loader_fn()` 100 times because the lock is released before loading. Fix in-process: single-flight per-key lock; fix at edge: Nginx `proxy_cache_lock on`.
2. **Stale Load After `invalidate()`:** Thread A misses $\rightarrow$ reads old DB value $\rightarrow$ Thread B updates DB and calls `invalidate()` $\rightarrow$ Thread A finishes and writes the stale value into cache.
3. **Slow Replica Overwriting Strong Primary `set()`:** Thread A misses on an eventual read $\rightarrow$ Thread B runs `strong_consistency=True` and writes fresh primary data via `set()` $\rightarrow$ slow Thread A finishes and overwrites cache with stale replica data.
4. **The Unified Fix (Generation Counter):** Bump a per-key integer generation on every `invalidate()` and `set()`. `get_or_set()` snapshots `gen` before calling `loader_fn()` and only writes the loaded value if the key's generation is still unchanged—eliminating both race #2 and race #3 with one counter.
5. **Sliding TTL Staleness Risk:** Extending TTL on every hit means an actively read hot key never expires on its own; adding an absolute `max_ttl` cap bounds worst-case staleness if an invalidation path is ever missed.



---

### 2.3 Business Logic & Indexing Engine (`src/controllers/comments.py` — Sprint 3)

#### Data Structures & Indexing Invariants

* **`CommentRecord(TypedDict)`:** Strict schema (`comment_id`, `post_id`, `user_id`, `content`, `parent_comment_id`, `is_pinned`, `created_at_ms`).
* **Five Coordinated Structures (all guarded by `self._lock`):**
* `_store: dict[int, CommentRecord]` — Primary key-value lookup ($O(1)$). Deleted records are popped from here (tombstones).
* `_all_ids: list[int]` — Globally sorted list of all minted comment IDs (supports sorted unfiltered `query_comments`).
* `_post_index: dict[int, list[int]]` — Sorted list of **top-level comments only** (`parent_comment_id is None`) per `post_id`.
* `_user_index: dict[int, list[int]]` — Sorted list of **all** comments (both top-level and replies) authored by `user_id`.
* `_reply_index: dict[int, list[int]]` — Sorted list of child reply IDs per `parent_comment_id`.


* **Sorted-Order Invariant (`_insert_sorted`):**
* Runs strictly while holding `self._lock` (preventing two threads from interleaving checks and breaking sort order).
* Fast path: if `not id_list or comment_id >= id_list[-1]`, executes $O(1)$ `id_list.append(comment_id)`.
* Fallback: if an out-of-order ID arrives (e.g., clock skew or `PUT` user re-indexing), executes `bisect.insort(id_list, comment_id)` ($O(N)$) so `bisect` never silently returns corrupted pages.



#### $O(\log N)$ Cursor Pagination Math (`_paginate_ids_locked`)

* **Upfront validation (`_validate_pagination`):** Rejects any `sort` not in `("asc", "desc")` and any `limit` outside `1..100` *before* DB routing or cache keying. This fixes two bugs: `limit=0` previously dumped the entire index (`len(results) == 0` never matched inside the loop), and `limit=500` vs `limit=100` previously created duplicate cache keys for identical pages.
* **Ascending (`sort="asc"`):**
* `start_idx = bisect.bisect_right(id_list, cursor_id)` if `cursor_id is not None` else `0`.
* `bisect_right` lands strictly *after* `cursor_id` (even if `cursor_id` was deleted or never existed), then walks forward collecting non-tombstoned records (`record = self._store.get(cid)`) until `len(results) == limit`.


* **Descending (`sort="desc"`):**
* `start_idx = bisect.bisect_left(id_list, cursor_id) - 1` if `cursor_id is not None` else `len(id_list) - 1`.
* `bisect_left - 1` lands strictly *before* `cursor_id`. If `cursor_id` is smaller than all elements, `start_idx == -1` and `range(-1, -1, -1)` cleanly yields `[]`.



#### Cache-First Reads, Versioned Invalidation & Strong Consistency

* **Cache-first flow (`_cached_read`):**
* **Eventual read (`strong_consistency=False`):** Calls `self.cache.get_or_set(key, _tracked_loader)`. Inside `_tracked_loader()`, a local `nonlocal loaded_from_db = True` flag is flipped and `self._route_read(strong_consistency=False)` runs.
* On a **cache `HIT`**: `_tracked_loader` never runs, `DatabaseRouter` is untouched, telemetry records `X-Cache-Status: HIT` and `X-DB-Node: cache`.
* On a **cache `MISS`**: `_tracked_loader` routes to a replica, acquires `self._lock`, loads from `_store`, caches the result, and records `X-Cache-Status: MISS` and `X-DB-Node: replica-X`.
* Using a local boolean instead of comparing global `self.cache.hits` before/after prevents concurrent threads from causing false-positive `HIT` telemetry.


* **Strong read (`strong_consistency=True`):** Bypasses `get_or_set` completely. Calls `_route_read(strong_consistency=True)` (hitting `primary`), runs `loader_fn()`, writes the fresh result into cache with `self.cache.set(key, value)`, and sets `X-Cache-Status: REFRESH`. This closes the race window that previously existed when doing `invalidate()` followed by `get_or_set()`.


* **$O(1)$ Versioned Cache Keys:**
* Post feeds key on `comments:post:{post_id}:v{version}:cursor:{cursor_id}:sort:{sort}:limit:{limit}`.
* Reply feeds key on `comments:replies:{parent_id}:v{version}:cursor:{cursor_id}:sort:{sort}:limit:{limit}`.
* Single comments key on `comments:item:{comment_id}`.
* On write, bumping `_post_cache_version[post_id] += 1` (or `_reply_cache_version[parent_id] += 1`) instantly invalidates *all* paginated cursors/sorts/limits for that post in $O(1)$ time without scanning keys.
* Version maps are plain `dict[int, int]` read via `.get(id, 0)` under `self._lock` (replacing `defaultdict(int)` so probing random/nonexistent IDs cannot leak memory).


* **Defensive Cloning (`_clone_cached`):** Clones cached `CommentResponse` objects via `model_copy()` so callers mutating returned objects cannot poison shared cache entries.

#### Mutations & Consistency Rules

* **`create_comment`:** Routes `WRITE` $\rightarrow$ mints Snowflake ID $\rightarrow$ inserts into `_store`, `_all_ids`, `_post_index[post_id]`, `_user_index[user_id]` $\rightarrow$ bumps `_post_cache_version[post_id]` $\rightarrow$ sets `INVALIDATED`.
* **`query_comments`:** Bypasses cache (`BYPASS`), routes `READ`. For the combined `(post_id, user_id)` filter, picks whichever index (`_user_index` vs `_post_index`) is shorter and enforces `parent_comment_id is None` on **both** branches so replies don't randomly appear or disappear depending on list length. *(Note: `user_id`-only and unfiltered queries still return both top-level comments and replies.)*
* **`replace_comment` (`PUT`):** Routes `WRITE`. If `user_id` changed, removes `comment_id` from old `_user_index` and `_insert_sorted`s into new `_user_index`. Bumps `_post_cache_version` (if top-level) or `_reply_cache_version` (if reply), and invalidates `comments:item:{comment_id}`.
* **`patch_comment` (`PATCH`):** Computes `updates = payload.model_dump(exclude_unset=True)` and validates `updates.keys() - ALLOWED_PATCH_FIELDS` (`{"content", "is_pinned"}`) **before** routing or mutating—preventing partial mutation or silent index corruption.
* **`delete_comment` (`DELETE`):** Routes `WRITE`. Pops root from `_store`, then runs an iterative BFS `deque` over `_reply_index` to pop all descendant replies and bump their reply versions, invalidating `comments:item:{cid}` for every deleted ID.
* **Complexity:** $O(1)$ for leaf comments; $O(1 + K)$ for a parent with $K$ descendants. Dead IDs stay in index lists and are skipped during pagination until PostgreSQL replaces in-memory indexes.


* **`create_reply`:** Routes `WRITE`. Verifies parent exists, inherits `parent["post_id"]`, inserts into `_store`, `_all_ids`, `_reply_index[parent_id]`, and `_user_index[user_id]`. Bumps `_reply_cache_version[parent_id]` only (does not unnecessarily invalidate top-level post pages).

#### Per-Request Telemetry (`ContextVar`)

* Storing `last_db_node` and `last_cache_status` directly on `self` caused cross-request races under concurrent FastAPI traffic.
* Moving them to `ContextVar` isolates telemetry per request context.
* **Remaining subtle caveat:** Creating `ContextVar` dynamically inside `__init__` leaks a tiny amount of memory if tests create hundreds of controllers (Python does not garbage-collect `ContextVar` instances). Moving them back to module scope fixes that.

---

### 2.4 Presentation Layer & App Lifecycle (`src/main.py` & `src/routers/comments.py`)

* **`src/main.py` (Current State):**
* Builds `app.state.controller = CommentController()` inside an async `lifespan` context manager at startup rather than import time, allowing production boot checks to fail cleanly and tests to inject custom controllers.
* Registers `comments_router` on `FastAPI(title="PulseStream Engine", version="1.0.0", lifespan=lifespan)`.
* Exposes `GET /health` returning `{"status": "healthy", "node_id": os.getenv("NODE_ID", "node-1"), "region": os.getenv("REGION", "us-east-2a")}`.




* **`src/routers/comments.py` (Current State):**
* Mounts 9 REST endpoints under `/api/v1` with `SortOrder = Literal["asc", "desc"]` and `PageLimit = Annotated[int, Query(ge=1, le=100)]`.
* Injects the controller per request via `get_controller(request)` returning `request.app.state.controller`.
* Uses **plain sync `def` handlers** deliberately: because `CommentController` acquires blocking `threading.Lock`s, FastAPI offloads `def` routes to its worker threadpool instead of blocking the async event loop, and `_attach_telemetry` executes in the exact same thread context where the `ContextVar`s were written.
* Attaches `X-DB-Node` and `X-Cache-Status` via `_attach_telemetry(response, controller)`.
* Maps `ValueError` from `patch_comment` to HTTP `422 Unprocessable Entity` and `None` / `False` results to HTTP `404 Not Found`.




* **Three Specific Gaps Still Pending in `main.py` & `comments.py`:**
1. **`NODE_ID` mismatch:** `CommentController` requires a numeric `NODE_ID` (`0..1023`) when `ENV=production`, while `/health` defaults `NODE_ID` to `"node-1"` (non-numeric).


2. **Missing `CORSMiddleware` & `503` handler in `main.py`:** A live browser UI needs `CORSMiddleware` with `expose_headers=["X-DB-Node", "X-Cache-Status"]`, and a downed DB node currently triggers an unhandled `500` instead of `503 Service Unavailable`.


3. **Dropped headers on `404` in `comments.py`:** Calling `_attach_telemetry(response, controller)` and then raising `HTTPException(404)` discards the headers attached to `response`; `HTTPException(..., headers=_telemetry_headers(controller))` preserves them.





---

### 2.5 Test Suite (`tests/test_idempotency.py`)

* **Why `pytest` failed with `ImportError`:** Line 6 tried `from src.routers.comments import controller`, which no longer exists after moving `controller` to `app.state.controller` in `lifespan`.


* **How the fixture fix works:**
* `@pytest.fixture def controller()` creates a clean `CommentController()` per test (removing the need for `reset_controller_state`).
* `@pytest.fixture def client(controller)` overrides `app.dependency_overrides[get_controller] = lambda: controller`, opens `with TestClient(app) as test_client:` (which triggers `lifespan`), and clears overrides on teardown.
* Removing the stray module-level `client = TestClient(app)` and passing `client` (plus `controller` for the 1M benchmark) into each test function restores all tests.


* **What the 1,000,000-record benchmark proves:** Seeds 1,000,000 chronological comments onto `post_id=999_999`, jumps directly to `cursor_id = base_id + 500_000` over HTTP for both `sort=asc` and `sort=desc` (`limit=20`), and asserts sub-15 ms end-to-end latency.

---

## 3. Exact Step-by-Step Request Traces

### Trace A: `POST /api/v1/posts/10/comments`

1. FastAPI parses JSON against `CommentCreate` (rejects empty `content` with `422`), resolves `Depends(get_controller)`, and dispatches `create_post_comment` to a worker thread.


2. `controller.create_comment(10, payload)` calls `_route_write()` $\rightarrow$ `DatabaseRouter.get_connection("WRITE")` acquires router lock, verifies `primary_down == False`, increments `stats["writes"]`, returns `"primary-dsn"`, and writes `"primary-dsn"` into the request's `ContextVar`.
3. `id_gen.next_id()` mints a 64-bit Snowflake ID; `decode()` extracts `Timestamp`.
4. Acquires `controller._lock` $\rightarrow$ writes `record` into `_store[cid]`, appends `cid` via `_insert_sorted` into `_all_ids`, `_post_index[10]`, `_user_index[user_id]`, increments `_post_cache_version[10]`, and releases `_lock`.
5. Sets cache telemetry `ContextVar` to `"INVALIDATED"`, returns `CommentResponse`.
6. Router calls `_attach_telemetry` $\rightarrow$ returns `201 Created` with `X-DB-Node: primary-dsn` and `X-Cache-Status: INVALIDATED`.



### Trace B: `GET /api/v1/posts/10/comments?limit=20&sort=asc` (3 Calls in Sequence)

1. **Call 1 (Cold Cache — `MISS`):**
* Validates `sort="asc"`, `1 <= 20 <= 100`. Reads `_post_cache_version.get(10, 0)` (say `1`).
* Builds key `comments:post:10:v1:cursor:None:sort:asc:limit:20`.
* `CacheAsideCoordinator.get_or_set` checks `_store` $\rightarrow$ missing $\rightarrow$ increments `misses`, releases cache lock, invokes `_tracked_loader()`.
* `_tracked_loader()` sets `loaded_from_db = True`, calls `DatabaseRouter.get_connection("READ", False)` $\rightarrow$ returns `"replica-1"`, acquires `controller._lock`, runs `_paginate_ids_locked`, releases lock.
* `CacheAsideCoordinator` re-acquires cache lock, stores `(results, now + 30.0)`.
* Controller clones each `CommentResponse`, sets telemetry `MISS` + `replica-1`. HTTP response: `200 OK`, `X-Cache-Status: MISS`, `X-DB-Node: replica-1`.




2. **Call 2 (Warm Cache — `HIT`):**
* Same key `...v1...` hits `CacheAsideCoordinator._store`, TTL is valid $\rightarrow$ increments `hits`, extends `expires_at` (sliding TTL), returns immediately without calling `_tracked_loader()` or `DatabaseRouter`.
* Controller clones list, sets telemetry `HIT` + `cache`. HTTP response: `200 OK`, `X-Cache-Status: HIT`, `X-DB-Node: cache`.




3. **Call 3 (`strong_consistency=true` — `REFRESH`):**
* Skips `get_or_set`, calls `DatabaseRouter.get_connection("READ", True)` $\rightarrow$ returns `"primary-dsn"` (increments `strong_reads`), loads fresh data under `controller._lock`, overwrites cache via `cache.set(key, value)`, sets telemetry `REFRESH` + `primary-dsn`. HTTP response: `200 OK`, `X-Cache-Status: REFRESH`, `X-DB-Node: primary-dsn`.





### Trace C: `DELETE /api/v1/comments/{parent_id}` (With 3 Nested Replies)

1. Routes `WRITE` to `"primary-dsn"`.
2. Acquires `controller._lock`, pops `parent_id` from `_store`.
3. Pushes direct children from `_reply_index[parent_id]` into BFS `deque`, popping all 3 descendants from `_store` and bumping each child's `_reply_cache_version`.
4. Bumps `_post_cache_version[post_id]` (since root was top-level) and releases `_lock`.
5. Invalidates `comments:item:{cid}` for root + all 3 replies, sets `INVALIDATED`.
6. Router returns `204 No Content` with `X-DB-Node: primary-dsn`, `X-Cache-Status: INVALIDATED`. Any subsequent `GET`/`PUT`/`PATCH`/`DELETE` on the parent or its 3 replies returns `404`.



---

## 4. Audit Ledger: Every Bug Found, Fixed, or Still Open

| # | Area | Bug / Issue | Root Cause | Current Status |
| --- | --- | --- | --- | --- |
| 1 | `router.py` | Infinite loop / broken locking in `CacheAsideCoordinator` | Used `while self._lock:` instead of `with self._lock:` | **Fixed** |
| 2 | `router.py` | `invalidate_prefix` wiped entire cache | Popped every key from `self._store.keys()` instead of matching keys | **Fixed** |
| 3 | `router.py` | Invalid `ttl <= 0` silently ignored | Fell back to `default_ttl` instead of raising `ValueError` | **Fixed** (`_resolve_ttl`) |
| 4 | `comments.py` | Cache hits still routed to DB | `_route_read()` called before `cache.get_or_set()` | **Fixed** (cache-first) |
| 5 | `comments.py` | Cross-request telemetry race | `self.last_db_node` / `self.last_cache_status` stored on shared singleton | **Fixed** (`ContextVar`) |
| 6 | `comments.py` | `strong_consistency` cache race | Non-atomic `invalidate()` then `get_or_set()` left stale refill window | **Fixed** (`cache.set()` + `REFRESH`) |
| 7 | `comments.py` | `query_comments(post_id, user_id)` inconsistent replies | `_post_index` excluded replies while `_user_index` included them; shorter list won | **Fixed** (both enforce top-level) |
| 8 | `comments.py` | `patch_comment` partial mutation & index corruption | `record.update()` ran without upfront whitelist validation | **Fixed** (`ALLOWED_PATCH_FIELDS` validated first) |
| 9 | `comments.py` | `defaultdict` memory leak on reads | Reading `_post_cache_version[id]` inserted `0` for nonexistent IDs | **Fixed** (plain `dict` + `.get(id, 0)`) |
| 10 | `comments.py` | Unsorted index race & `limit=0` full dump | Unsynchronized `_insert_sorted`; `len == 0` never broke loop | **Fixed** (`self._lock` + upfront validation) |
| 11 | `comments.py` | Orphaned replies after parent delete | `delete_comment` popped only root | **Fixed** (BFS cascade $O(1+K)$) |
| 12 | `comments.py` | Cached list/object aliasing | Returning raw cached `list[CommentResponse]` | **Fixed** (`model_copy()`) |
| 13 | `main.py` | `NODE_ID` type clash (`"node-1"` vs int `0..1023`) | `/health` defaults to `"node-1"`, Snowflake expects int

 | **Open** |
| 14 | `main.py` | Missing `CORSMiddleware` & `503` handler | Not yet applied to `src/main.py`

 | **Open** |
| 15 | `routers/comments.py` | `404` drops `X-DB-Node` / `X-Cache-Status` | Headers mutated on `response` before raising `HTTPException`

 | **Open** |
| 16 | `controllers/comments.py` | Minor `ContextVar` leak in repeated test runs | `ContextVar` created dynamically inside `__init__` | **Open** (move to module level) |
| 17 | `router.py` | Stale loader overwrite & unbounded sliding TTL | Missing per-key generation counter & `max_ttl` cap | **Open** (optional before Redis) |
| 18 | `tests/test_idempotency.py` | `ImportError: cannot import name 'controller'` | Still references removed module global + stray `TestClient(app)` | **Open** (fixture fix ready) |
| 19 | Multi-node | Local `_store` and local version counters not shared across workers | In-memory Python dicts live inside one process | **Planned** (solved by PostgreSQL + Redis) |

---

## 5. Detailed Technical Blueprint: What Is Planned Next

### Phase A — Close Sprint 3 Cleanly (Baseline Lock-In)

1. **Fix `src/dal/router.py`:** Add `DatabaseUnavailableError(RuntimeError)`, optionally add per-key generation counter + `max_ttl` cap on `CacheAsideCoordinator` so you own the concurrency fix.
2. **Fix `src/main.py` & `src/routers/comments.py`:** Standardize numeric `NODE_ID` (`"1"`), add `CORSMiddleware` (exposing `X-DB-Node`, `X-Cache-Status`), add `DatabaseUnavailableError` $\rightarrow$ `503` handler, pass `_telemetry_headers` into `404` `HTTPException`s, and add lazy fallback in `get_controller`.
3. **Fix `src/controllers/comments.py`:** Move `_db_node_var` and `_cache_status_var` back to module scope.
4. **Verify tests & write Sprint 3 ADRs:**
* Apply fixture fix to `tests/test_idempotency.py` and confirm all 24 tests pass (`uv run pytest -v -s`).
* Write `tests/test_dal_and_cache.py` covering round-robin replicas, failover/rejoin, `503` when all nodes down, sliding TTL, >80% hit ratio, and `X-DB-Node`/`X-Cache-Status` headers.
* Write `docs/04-caching-cdn-and-global.md` and `docs/05-db-acid-cap-replication.md`.



---

### Phase B — Real Persistence & UI-Ready Backend (PostgreSQL + Redis)

This is the pivot that turns `pulsestream-engine` into a real production backend capable of running across multiple stateless containers and serving a public UI.

1. **Centralized Config (`src/config.py` with `pydantic-settings`):**
* Loads `ENV`, `NODE_ID` (int `0..1023`), `REGION`, `DATABASE_PRIMARY_URL`, `DATABASE_REPLICA_URLS` (list), `REDIS_URL`, `CORS_ORIGINS`, `CACHE_TTL_SECONDS`, and `CACHE_MAX_TTL_SECONDS` from `.env` / environment variables.


2. **PostgreSQL Primary + Read Replica Schema (SQLAlchemy 2.0 + Alembic):**
* **`posts` table (new — required for a real UI):**
* `post_id BIGINT PRIMARY KEY` (Snowflake ID)
* `title VARCHAR(200) NOT NULL`
* `body TEXT NOT NULL`
* `author_name VARCHAR(64) NOT NULL`
* `created_at_ms BIGINT NOT NULL`
* Exposed via `src/routers/posts.py` (`POST /api/v1/posts`, `GET /api/v1/posts`, `GET /api/v1/posts/{post_id}`).


* **`comments` table (replaces `_store` and secondary Python lists):**
* `comment_id BIGINT PRIMARY KEY` (Snowflake ID)
* `post_id BIGINT NOT NULL REFERENCES posts(post_id) ON DELETE CASCADE`
* `parent_comment_id BIGINT NULL REFERENCES comments(comment_id) ON DELETE CASCADE`
* `user_id BIGINT NOT NULL`
* `author_name VARCHAR(64)` (optional display name for UI)
* `content TEXT NOT NULL`
* `is_pinned BOOLEAN NOT NULL DEFAULT FALSE`
* `created_at_ms BIGINT NOT NULL`
* `updated_at_ms BIGINT NULL`


* **Composite B-Tree Indexes (replaces Python `bisect` lists with real SQL $O(\log N)$ cursor seeks):**
* `idx_comments_post_top_level ON comments (post_id, comment_id) WHERE parent_comment_id IS NULL`
* `idx_comments_parent_cursor ON comments (parent_comment_id, comment_id) WHERE parent_comment_id IS NOT NULL`
* `idx_comments_user_cursor ON comments (user_id, comment_id)`


* **SQL Cursor Query:**
```sql
-- ASC page after cursor_id
SELECT * FROM comments
WHERE post_id = :post_id
  AND parent_comment_id IS NULL
  AND comment_id > :cursor_id
ORDER BY comment_id ASC
LIMIT :limit;

```


* **Declarative Hash Partitioning (Sprint 5 scale showcase):** Partition `comments` by `HASH (post_id)` across 4–8 partitions so PostgreSQL prunes partitions on every post query.
* **Real `DatabaseRouter` Engine Routing:** `DatabaseRouter.get_connection(...)` returns an actual SQLAlchemy engine/pool (Primary engine for `WRITE`/`strong_consistency`, round-robin Replica engine for eventual `READ`).


3. **Redis Shared Cache & Version Store (`redis-py`):**
* Replaces process-local `_store` and `_post_cache_version` dicts:
* Keys serialized with **`orjson`** for fast JSON encoding/decoding.
* Version counters live in Redis via atomic **`INCR comments:post:{post_id}:ver`** ($O(1)$, globally consistent across all API containers).
* Active TTL expiration + `maxmemory-policy allkeys-lru` prevents unbounded memory growth automatically.
* Supports dual-mode repository/cache factory so `pytest` unit tests stay sub-second in-memory while integration tests and Docker run against real Postgres + Redis.




4. **Public Safety Guards for Live Users:**
* Basic Redis sliding-window rate limiting (e.g., per-IP writes per minute) so public visitors cannot flood the live deployment.



---

### Phase C — Multi-Protocol Endpoints (Sprint 4)

1. **Real-Time WebSockets (`src/routers/ws.py`):**
* Endpoint: `ws://.../ws/posts/{post_id}`.
* Backed by **Redis Pub/Sub** (`channel: post:{post_id}`): when a user posts a comment to `api-node-1`, `api-node-1` publishes the event to Redis, and `api-node-1`, `api-node-2`, and `api-node-3` fan it out immediately to every browser connected to that post.


2. **GraphQL (`src/routers/graphql.py` with `strawberry-graphql`):**
* Endpoint: `POST /graphql` allowing clients to fetch a post, its top-level comments, and nested replies in a single HTTP round-trip (using DataLoaders to prevent N+1 SQL queries).


3. **Internal gRPC Contract (`proto/moderation.proto`):**
* Defines `ModerationService` with `rpc CheckContent(CommentRequest) returns (ModerationVerdict)` illustrating strongly typed internal service-to-service boundaries alongside external REST/GraphQL/WS.



---

### Phase D — Multi-Container Cluster, Benchmarks & Public Deployment (Sprint 5)

1. **Containerization (`Dockerfile`, `docker-compose.yml`):**
* Multi-stage Python 3.12 + `uv` Dockerfile.
* Compose topology: 3 stateless FastAPI containers (`api-node-1`, `api-node-2`, `api-node-3` with `NODE_ID=1`, `2`, `3`), PostgreSQL Primary + Read Replica (WAL streaming replication), Redis, and Reverse Proxy.


2. **Reverse Proxy & Edge Micro-Cache (`nginx/nginx.conf` + Caddy TLS in production):**
* Upstream load balancing across the 3 API nodes, active health checks on `/health`, `proxy_cache` with **`proxy_cache_lock on`** (edge stampede protection), `X-Served-By` header, and WebSocket `Upgrade`/`Connection` forwarding.
* For public internet deployment on an Ubuntu VPS: automatic HTTPS/WSS via Caddy (or Nginx + Let's Encrypt) exposing `https://api.<domain>` to your frontend UI.


3. **Load & Latency Benchmarking (`benchmarks/load_test.py`, `benchmarks/k6_script.js`):**
* Measure throughput (RPS) and `p50` / `p95` / `p99` latency comparing 1 API node (no cache) vs. 3 API nodes + Redis + Nginx edge micro-cache.


4. **Final ADR & Live UI:**
* Write `docs/03-scaling-and-ha.md` (vertical vs. horizontal scaling, diminishing returns, elasticity, availability nines).
* Build and connect a clean frontend UI (posts list, live comment thread with cursor "Load More", real-time WebSocket updates, reply nesting, plus an optional live "System Telemetry" badge showing `X-DB-Node` and `X-Cache-Status` right in the UI—which looks awesome in demos).

