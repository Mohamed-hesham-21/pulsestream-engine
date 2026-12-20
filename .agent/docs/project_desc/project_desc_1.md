## Part 1: Ground-Truth Engineering Brief

### What PulseStream Engine Is

**PulseStream Engine (`pulsestream-engine`)** is a high-throughput, distributed discussion and comments backend built with Python 3.12 and FastAPI. It started as a hands-on system design project to implement core distributed-systems primitives from scratch without black-box frameworks, and is now evolving into a **real, publicly deployable backend** (backed by PostgreSQL and Redis) designed to power a live frontend UI.

The architecture follows a strict **Three-Tier MVC + Data Access Layer (DAL)** separation:

* **Presentation / API Layer (`src/routers/`):** Thin HTTP endpoints handling input validation, dependency injection, status codes, and diagnostic telemetry headers.


* **Business Logic Layer (`src/controllers/`):** Orchestrates ID generation, pagination, consistency policies, cache coordination, and write invalidation.
* **Data Access & Distributed Core (`src/dal/`, `src/distributed/`):** Owns primary/replica routing, failover topology, TTL caching, Snowflake IDs, consistent hashing, and quorum consensus.

---

### What Has Been Built Until Now

#### Sprint 1 — Distributed Systems Core (Completed & Verified)

* **64-bit Snowflake ID Generator (`src/distributed/snowflake.py`):** Generates chronologically sortable, globally unique 64-bit integer IDs (`Timestamp` + `node_id` `0..1023` + per-millisecond sequence), avoiding centralized auto-increment bottlenecks across horizontally scaled nodes.
* **Consistent Hash Ring (`ConsistentHashRing`):** 128-bit MD5 ring with virtual nodes to distribute keys evenly across storage shards while minimizing key remapping when nodes join or leave.
* **Quorum Consensus Simulator (`QuorumCluster`):** Configurable $N, R, W$ quorum logic demonstrating CAP trade-offs ($R + W > N$ for strong consistency vs. lower-quorum high availability).

#### Sprint 2 — MVC REST API & $O(\log N)$ Scale Pagination (Completed & Verified)

* **Strict Pydantic v2 Contracts (`src/models/schemas.py`):** Typed request/response schemas (`CommentCreate`, `CommentReplace`, `CommentPatch`, `CommentResponse`) with validation constraints.
* **Versioned REST Endpoints (`src/routers/comments.py`):** Full CRUD and nested reply routes under `/api/v1` enforcing proper HTTP semantics (`POST` non-idempotent `201`, `PUT` idempotent full replacement with user-index re-indexing, `PATCH` partial update, `DELETE` `204` then `404`), with `PageLimit` constrained to `1..100` and `SortOrder` restricted to `"asc" | "desc"`.


* **$O(\log N)$ Cursor Pagination:** Binary-search (`bisect`) cursor pagination benchmarked against **1,000,000 seeded comments** on a single post, jumping directly to depth 500,000 in both `ASC` and `DESC` directions in under 15 ms.

#### Sprint 3 — DAL, Caching & Concurrency Hardening (In Progress — Core Built, Final Polish Pending)

* **`DatabaseRouter` (`src/dal/router.py`):**
* Thread-safe (`threading.Lock`) routing: `WRITE` operations and `strong_consistency=True` reads route exclusively to `primary`; standard `READ` operations load-balance round-robin across healthy replicas with optional fallback to `primary`.
* Full node lifecycle and split-brain guards: `failover_to_standby()`, `set_standby()`, `rejoin_as_replica()`, `add_replica()`, `mark_replica_down()`, `heal_replica()`, and live counters (`writes`, `strong_reads`, `replica_reads`, `fallback_reads`, `failovers`).


* **`CacheAsideCoordinator` (`src/dal/router.py`):**
* Thread-safe in-memory TTL cache using `time.monotonic()` (immune to wall-clock drift).
* Releases `self._lock` while executing `loader_fn()` on cache misses so slow storage fetches never block concurrent cache hits.
* Implements **sliding TTL** (extends expiration on hot hits), strict TTL validation, safe `None` caching via `(value, expires_at)` tuples, `set()`, `invalidate()`, `invalidate_prefix()`, and `hit_ratio` tracking.


* **Hardened `CommentController` (`src/controllers/comments.py`):**
* **Cache-first reads:** Cache `HIT` skips `DatabaseRouter` entirely (`X-DB-Node: cache`); `DatabaseRouter` is invoked only on cache `MISS` or `strong_consistency=True` (`REFRESH` via `cache.set()`).
* **$O(1)$ versioned invalidation:** Uses per-post and per-parent version counters (`v{version}`) in plain `dict`s (avoiding `defaultdict` memory leaks on nonexistent IDs and avoiding $O(N)$ prefix scans).
* **Thread-safe indexes & invariants:** Guards `_store` and secondary indexes (`_all_ids`, `_post_index`, `_user_index`, `_reply_index`) with `self._lock`, maintains monotonic sort order via `_insert_sorted`, clones cached Pydantic models (`model_copy()`), and enforces top-level comment consistency in `query_comments(post_id, user_id)`.
* **Safe mutations:** Atomic field-whitelist validation in `patch_comment` (`content`, `is_pinned`) before routing/writing, and BFS cascade delete ($O(1)$ for leaf comments, $O(1 + K)$ for $K$ descendant replies).


* **FastAPI Lifespan & Telemetry Wiring (`src/main.py`, `src/routers/comments.py`):**
* `main.py` initializes `app.state.controller = CommentController()` inside an async `lifespan` context manager at boot rather than import time, mounts `comments_router`, and exposes `GET /health` with `status`, `node_id`, and `region`.
* `comments.py` injects the controller via `Depends(get_controller)`, runs endpoints as sync `def` handlers (offloading blocking `threading.Lock` work to FastAPI's threadpool without stalling the event loop), accepts `strong_consistency: bool = False`, maps `ValueError` on `PATCH` to `422`, and attaches `X-DB-Node` and `X-Cache-Status` headers via `_attach_telemetry`.





---

### Honest Ground-Truth: Open Rough Edges Right Now

Before moving to PostgreSQL and Redis, these exact items are still open in your current code:

1. **`NODE_ID` type clash:** `CommentController` requires a numeric `NODE_ID` (`0..1023`) in production for Snowflake bit-packing, while `main.py` `/health` defaults `NODE_ID` to the string `"node-1"`—which would crash startup if used in production.


2. **Missing `main.py` & `router.py` HTTP guards:** `DatabaseUnavailableError` $\rightarrow$ `503 Service Unavailable` handler, `CORSMiddleware` (with `expose_headers=["X-DB-Node", "X-Cache-Status"]`), and preserving telemetry headers on `404` `HTTPException` responses are designed but need to be applied.
3. **Module-level `ContextVar`:** Moving `_db_node_var` and `_cache_status_var` from `__init__` back to module scope avoids minor leaks when tests instantiate many controllers.
4. **Optional cache-concurrency polish:** Adding a per-key generation counter (to reject stale slow loads overwriting `invalidate()` or `strong_consistency` `set()`) and an absolute `max_ttl` cap on sliding TTL.
5. **Sprint 3 verification & ADRs:** Applying the `tests/test_idempotency.py` fixture fix so all 24 existing tests pass, writing/running `tests/test_dal_and_cache.py`, and writing `docs/04-caching-cdn-and-global.md` and `docs/05-db-acid-cap-replication.md`.

---

### Full Planned Roadmap (From Today to Public Launch + UI)

| Phase | Deliverables | Why It Matters |
| --- | --- | --- |
| **1. Close Sprint 3** | Fix `NODE_ID`, `503` handler, CORS, `404` headers, `ContextVar` scope; run `pytest` (`test_idempotency.py` + `test_dal_and_cache.py`); write ADRs `04` & `05`. | Locks in a clean, passing baseline before swapping storage engines. |
| **2. Production Persistence & UI Foundation** | `src/config.py` (`pydantic-settings`), **PostgreSQL** (Primary + Replica, SQLAlchemy 2.0 + Alembic, composite B-tree indexes `(post_id, comment_id)` & `(parent_comment_id, comment_id)`), **Redis** (shared cache + `INCR` version counters + active TTL/LRU), **`/api/v1/posts`** thread endpoints, basic author display & rate limiting. | Replaces single-process RAM dicts with durable, multi-node shared storage and gives a frontend UI real threads to browse and comment on. |
| **3. Sprint 4 — Multi-Protocol Layer** | WebSockets (`src/routers/ws.py` + Redis Pub/Sub for live post streams), GraphQL (`src/routers/graphql.py` with Strawberry), gRPC contract (`proto/moderation.proto`). | Enables real-time live comment feeds in the UI and showcases REST + WS + GraphQL + gRPC side-by-side. |
| **4. Sprint 5 — Cluster, Benchmarks & Launch** | `Dockerfile`, `docker-compose.yml` (3 stateless FastAPI nodes, Postgres Primary/Replica, Redis, Nginx/Caddy reverse proxy with `proxy_cache_lock`), `benchmarks/load_test.py` & `benchmarks/k6_script.js`, ADR `03`, live VPS deployment with HTTPS, and public Frontend UI. | Proves horizontal scaling under load with empirical p50/p95/p99 numbers and puts the live app on the internet for anyone to use. |

---

## Part 2: Complete `README.md`

Save the block below as your root `README.md` (update the repo URL/links if needed).

```markdown
# PulseStream Engine

A high-throughput, distributed discussion and comments backend built with **Python 3.12** and **FastAPI**.

PulseStream Engine bridges real-world distributed systems engineering with production backend design—combining 64-bit Snowflake ID generation, consistent hashing, quorum consensus modeling, $O(\log N)$ cursor pagination, primary/replica database routing, and cache-aside coordination on a roadmap toward full **PostgreSQL + Redis** persistence, multi-protocol delivery (REST, WebSockets, GraphQL, gRPC), and a live public UI.

---

## Architecture Overview

### Current Three-Tier MVC + DAL Architecture (Sprints 1–3)

```text
                      ┌──────────────────────────────────────────┐
                      │         Client / Frontend UI             │
                      └────────────────────┬─────────────────────┘
                                           │ HTTP / JSON (REST /api/v1)
                                           ▼
                      ┌──────────────────────────────────────────┐
                      │   FastAPI Router (src/routers/comments)  │
                      │  • Pydantic v2 validation & Query guards │
                      │  • Depends(get_controller) via lifespan  │
                      │  • X-DB-Node & X-Cache-Status telemetry  │
                      └────────────────────┬─────────────────────┘
                                           │
                                           ▼
                      ┌──────────────────────────────────────────┐
                      │   CommentController (src/controllers/)   │
                      │  • Snowflake 64-bit ID minting           │
                      │  • Versioned cache keys (O(1) invalid.)  │
                      │  • O(log N) bisect cursor pagination     │
                      │  • ContextVar per-request telemetry      │
                      └──────────┬───────────────────┬───────────┘
                                 │                   │
                 Cache HIT       │                   │ Cache MISS / WRITE /
                 (skips DB)      ▼                   ▼ strong_consistency=True
           ┌──────────────────────────┐    ┌────────────────────────────────┐
           │  CacheAsideCoordinator   │    │        DatabaseRouter          │
           │  • Thread-safe TTL store │    │  • WRITE / Strong -> Primary   │
           │  • Sliding TTL on hits   │    │  • Eventual READ  -> Replicas  │
           │  • Lock-free loader_fn   │    │  • Round-robin & failover      │
           └──────────────────────────┘    └────────────────────────────────┘
```

### Target Production Cluster Architecture (PostgreSQL + Redis + Multi-Node)

```text
   Browser UI / Clients
            │  HTTPS / WSS
            ▼
   ┌─────────────────────────┐
   │  Nginx / Caddy Proxy    │  TLS, load balancing, proxy_cache_lock (stampede guard)
   └───────────┬─────────────┘
               │
     ┌─────────┼─────────┐
     ▼         ▼         ▼
  [API-1]   [API-2]   [API-3]   Stateless FastAPI nodes (distinct NODE_IDs)
     │         │         │
     ├─────────┴─────────┤──────────────────────────┐
     ▼                                              ▼
┌────────────────────────────┐         ┌────────────────────────────┐
│           Redis            │         │  PostgreSQL Primary +      │
│  • Shared cache-aside TTL  │         │  Read Replicas             │
│  • O(1) INCR version keys  │         │  • Composite B-tree cursor │
│  • WebSocket Pub/Sub bus   │         │    indexes & partitioning  │
└────────────────────────────┘         └────────────────────────────┘
```

---

## Core Engineering Pillars

### 1. Distributed Systems Core (`src/distributed/`)
* **64-bit Snowflake ID Generator (`snowflake.py`):** Mints time-ordered, globally unique 64-bit IDs combining a millisecond timestamp, a 10-bit `node_id` (`0..1023`), and a per-millisecond sequence number. Enables decentralized ID generation across multiple API nodes without database round-trips or sequence locks.
* **Consistent Hash Ring:** 128-bit MD5 ring with virtual nodes for balanced shard placement and minimal key movement during cluster scaling.
* **Quorum Consensus Simulator:** Configurable $(N, R, W)$ quorum model demonstrating strong consistency ($R + W > N$) versus high-availability configurations.

### 2. High-Throughput Pagination & Indexing (`src/controllers/comments.py`)
* **$O(\log N)$ Cursor Pagination:** Eliminates $O(N)$ `OFFSET` scans by seeking directly to `cursor_id` via binary search (`bisect_right` for `asc`, `bisect_left - 1` for `desc`).
* **Secondary Indexes:** Maintains sorted `_post_index` (top-level comments), `_user_index` (all user comments/replies), `_reply_index` (per-parent threads), and `_all_ids` under a thread-safe lock.
* **Controlled Mutations:** Whitelisted `PATCH` fields (`content`, `is_pinned`) protect secondary indexes from silent corruption; `PUT` re-indexes `_user_index` atomically on ownership transfer; `DELETE` performs tombstone removal with BFS cascade to descendant replies ($O(1)$ for leaf comments, $O(1 + K)$ for $K$ replies).

### 3. Data Access Layer & Caching (`src/dal/router.py`)
* **Primary / Standby / Replica Routing (`DatabaseRouter`):**
  * Routes all `WRITE` operations and `strong_consistency=True` reads to `primary`.
  * Balances standard `READ` traffic round-robin across healthy replicas, with configurable fallback to `primary` if all replicas fail.
  * Supports live standby promotion (`failover_to_standby`), split-brain-safe recovery (`rejoin_as_replica`), and replica health toggling (`mark_replica_down`, `heal_replica`).
* **Cache-Aside Coordination (`CacheAsideCoordinator`):**
  * Cache-first read path: cache `HIT` bypasses database routing entirely (`X-DB-Node: cache`).
  * Uses `time.monotonic()` for clock-safe TTL expiration and releases the internal lock while executing `loader_fn()` so slow database queries never block concurrent cache hits.
  * Uses $O(1)$ versioned keys (`comments:post:{post_id}:v{version}:...`) to invalidate paginated feeds without $O(N)$ prefix scans.
  * Returns cloned Pydantic responses (`model_copy()`) to prevent cross-request object aliasing.

---

## REST API Reference (`/api/v1`)

| Method | Endpoint | Semantics | Description |
| :--- | :--- | :--- | :--- |
| `GET` | `/health` | Read-only | Returns node health, `node_id`, and `region` for load balancers |
| `POST` | `/api/v1/posts/{post_id}/comments` | Non-idempotent (`201`) | Creates a new top-level comment on a post |
| `GET` | `/api/v1/posts/{post_id}/comments` | Idempotent (`200`) | Cursor-paginated top-level comments (`cursor_id`, `sort`, `limit`, `strong_consistency`) |
| `GET` | `/api/v1/comments` | Idempotent (`200`) | Multi-filter query (`post_id`, `user_id`, `cursor_id`, `sort`, `limit`, `strong_consistency`) |
| `GET` | `/api/v1/comments/{comment_id}` | Idempotent (`200`/`404`) | Fetches a single comment (`strong_consistency` supported) |
| `PUT` | `/api/v1/comments/{comment_id}` | Idempotent (`200`/`404`) | Full replacement of comment fields; updates `_user_index` on owner change |
| `PATCH` | `/api/v1/comments/{comment_id}` | Idempotent (`200`/`404`/`422`) | Partial update restricted to allowed fields (`content`, `is_pinned`) |
| `DELETE` | `/api/v1/comments/{comment_id}` | `204` then `404` | Tombstone delete with descendant reply cascade |
| `POST` | `/api/v1/comments/{comment_id}/replies` | Non-idempotent (`201`/`404`) | Creates a reply inheriting the parent's `post_id` |
| `GET` | `/api/v1/comments/{comment_id}/replies` | Idempotent (`200`/`404`) | Cursor-paginated replies for a parent comment |

### Diagnostic Response Headers
* `X-DB-Node`: Identifies the serving tier (`cache`, `replica-1`, `replica-2`, `primary-dsn`).
* `X-Cache-Status`: Reports cache disposition (`HIT`, `MISS`, `REFRESH`, `BYPASS`, `INVALIDATED`).

---

## Engineering Trade-Offs & Consistency Model

| Dimension | Current Behavior | Trade-Off & Production Evolution |
| :--- | :--- | :--- |
| **Read Consistency** | Standard reads (`strong_consistency=False`) are **eventually consistent** (served from cache or read replicas). Only `strong_consistency=True` bypasses cache reads, queries `primary`, and refreshes the cache (`REFRESH`). | Trades strict read-after-write guarantees on default reads for high throughput and low primary load. |
| **Delete Complexity** | $O(1)$ for leaf comments; $O(1 + K)$ synchronous BFS cascade for $K$ descendant replies. Dead IDs stay in sorted index lists and are skipped during pagination. | Eliminates $O(N)$ list shifts in memory; in PostgreSQL, native B-tree indexes + `VACUUM` replace in-memory tombstones. |
| **Cache State & Versions** | In-process memory dict + local version counters + sliding TTL. | Works within a single worker process; **Redis** replaces local dicts with shared `INCR` version counters, active TTL expiration, and `allkeys-lru` eviction across multiple API nodes. |
| **Concurrency Model** | Sync `def` FastAPI routes execute blocking `threading.Lock` controller calls in FastAPI's threadpool; `ContextVar` isolates per-request telemetry. | Keeps the async event loop unblocked without corrupting shared headers across concurrent requests. |

---

## Performance Benchmarks

### 1,000,000-Comment Cursor Pagination Benchmark (`tests/test_idempotency.py`)
Seeds **1,000,000 chronological comments** onto a single post and executes HTTP cursor pagination jumping directly to **depth 500,000** (`limit=20`):

| Operation | Dataset Size | Seek Depth | Complexity | Target SLA |
| :--- | :--- | :--- | :--- | :--- |
| `GET /posts/{id}/comments?sort=asc` | 1,000,000 | 500,000 | $O(\log N)$ | `< 15 ms` |
| `GET /posts/{id}/comments?sort=desc` | 1,000,000 | 500,000 | $O(\log N)$ | `< 15 ms` |

*Cluster throughput (RPS) and `p50` / `p95` / `p99` latency benchmarks (single node vs. 3-node cluster + Nginx micro-cache + PostgreSQL + Redis) will be recorded in Sprint 5 via `benchmarks/load_test.py` and `benchmarks/k6_script.js`.*

---

## Repository Structure

```text
pulsestream-engine/
├── src/
│   ├── main.py                  # FastAPI app, lifespan startup, /health (CORS & 503 handler planned)
│   ├── config.py                # [Planned] pydantic-settings env config (DB, Redis, NODE_ID, CORS)
│   ├── distributed/
│   │   ├── snowflake.py         # 64-bit Snowflake ID generator
│   │   ├── consistent_hash.py   # 128-bit MD5 consistent hash ring
│   │   └── quorum.py            # CAP / quorum consensus simulator
│   ├── dal/
│   │   └── router.py            # DatabaseRouter & CacheAsideCoordinator
│   ├── models/
│   │   └── schemas.py           # Pydantic v2 request/response schemas
│   ├── controllers/
│   │   └── comments.py          # CommentController (routing, caching, pagination, indexing)
│   └── routers/
│       ├── comments.py          # /api/v1 REST endpoints + telemetry headers
│       ├── posts.py             # [Planned] /api/v1/posts thread management for UI
│       ├── ws.py                # [Planned] Real-time WebSockets (ws/posts/{post_id})
│       └── graphql.py           # [Planned] Strawberry GraphQL endpoint
├── proto/
│   └── moderation.proto         # [Planned] Internal gRPC moderation service contract
├── tests/
│   ├── test_idempotency.py      # REST semantics, validation & 1M cursor benchmark
│   └── test_dal_and_cache.py    # [In Progress] Router failover, hit-ratio & header tests
├── benchmarks/                  # [Planned] load_test.py & k6_script.js
├── nginx/                       # [Planned] nginx.conf load balancer & proxy_cache_lock
├── docs/                        # Architecture Decision Records (ADRs 01–06)
├── Dockerfile                   # [Planned] Multi-stage Python 3.12 container image
├── docker-compose.yml           # [Planned] 3 API nodes + Postgres Primary/Replica + Redis + Proxy
└── pyproject.toml               # uv / Python 3.12 dependencies
```

---

## Local Development & Quickstart

### Prerequisites
* Python 3.12+
* [`uv`](https://docs.astral.sh/uv/) package manager

### Setup & Run
```bash
# 1. Install dependencies
uv sync

# 2. Start the development server
uv run uvicorn src.main:app --reload --port 8000

# 3. Explore interactive OpenAPI docs
#    [http://127.0.0.1:8000/docs](http://127.0.0.1:8000/docs)
```

### Run Test Suite
```bash
uv run pytest -v -s
```

### Example Requests
```bash
# Health check
curl [http://127.0.0.1:8000/health](http://127.0.0.1:8000/health)

# Create a comment (writes to primary, invalidates post version)
curl -i -X POST [http://127.0.0.1:8000/api/v1/posts/1/comments](http://127.0.0.1:8000/api/v1/posts/1/comments) \
  -H "Content-Type: application/json" \
  -d '{"user_id": 42, "content": "Hello PulseStream!"}'

# 1st read -> X-Cache-Status: MISS, X-DB-Node: replica-1
curl -i "[http://127.0.0.1:8000/api/v1/posts/1/comments?limit=20&sort=asc](http://127.0.0.1:8000/api/v1/posts/1/comments?limit=20&sort=asc)"

# 2nd read -> X-Cache-Status: HIT, X-DB-Node: cache
curl -i "[http://127.0.0.1:8000/api/v1/posts/1/comments?limit=20&sort=asc](http://127.0.0.1:8000/api/v1/posts/1/comments?limit=20&sort=asc)"

# Strong consistency read -> X-Cache-Status: REFRESH, X-DB-Node: primary-dsn
curl -i "[http://127.0.0.1:8000/api/v1/posts/1/comments?strong_consistency=true](http://127.0.0.1:8000/api/v1/posts/1/comments?strong_consistency=true)"
```

---

## Project Roadmap & Status

### Completed
- [x] **Sprint 1:** 64-bit Snowflake IDs, Consistent Hashing (MD5 ring), Quorum Consensus simulator, and unit tests.
- [x] **Sprint 2:** Versioned `/api/v1` REST API, Pydantic v2 validation, secondary indexes, REST idempotency tests, and 1,000,000-record $O(\log N)$ cursor benchmark.

### In Progress (Sprint 3 — DAL, Caching & Hardening)
- [x] Thread-safe `DatabaseRouter` (primary/replica routing, standby failover, split-brain-safe rejoin).
- [x] Thread-safe `CacheAsideCoordinator` (monotonic sliding TTL, lock-free loader, `set`/`invalidate`).
- [x] Hardened `CommentController` + `lifespan` startup + `X-DB-Node` / `X-Cache-Status` headers.
- [ ] Align `NODE_ID` config (`0..1023` numeric), add `DatabaseUnavailableError` $\rightarrow$ `503` handler, add `CORSMiddleware`, preserve telemetry headers on `404`, and move `ContextVar` to module scope.
- [ ] Optional cache race hardening: per-key generation counter + absolute `max_ttl` cap.
- [ ] Finalize `tests/test_idempotency.py` fixtures & add `tests/test_dal_and_cache.py`.
- [ ] Write ADRs `04-caching-cdn-and-global.md` and `05-db-acid-cap-replication.md`.

### Planned (Production Persistence, Multi-Protocol & Public Deployment)
- [ ] **Real Persistence & UI Readiness:**
  - `src/config.py` (`pydantic-settings`) for environment-driven config.
  - **PostgreSQL** Primary + Read Replica (SQLAlchemy 2.0 + Alembic migrations + composite B-tree cursor indexes & hash partitioning).
  - **Redis** backend for shared cache-aside TTL, atomic `INCR` version counters, and cross-node Pub/Sub.
  - `/api/v1/posts` thread endpoints, author metadata, and rate limiting for live UI support.
- [ ] **Sprint 4 — Multi-Protocol Endpoints:**
  - Real-time WebSockets (`ws://.../ws/posts/{post_id}`) backed by Redis Pub/Sub.
  - GraphQL (`POST /graphql`) via `strawberry-graphql`.
  - Internal gRPC contract (`proto/moderation.proto`).
- [ ] **Sprint 5 — Cluster, Load Benchmarks & Public Deployment:**
  - `Dockerfile`, `docker-compose.yml` (3 FastAPI nodes, Postgres Primary/Replica, Redis, reverse proxy).
  - `nginx/nginx.conf` (upstream load balancing, `proxy_cache_lock on`, `X-Served-By`).
  - Load benchmarks (`benchmarks/load_test.py`, `benchmarks/k6_script.js`) and ADR `03-scaling-and-ha.md`.
  - Public HTTPS deployment + connected Frontend UI.

---

## Architecture Decision Records (ADRs)

| ADR | Topic | Status |
| :--- | :--- | :--- |
| `docs/01-distributed-core.md` | Snowflake IDs, Consistent Hashing & Quorum Consensus | Completed |
| `docs/02-mvc-and-three-tier.md` | Three-Tier MVC, REST Idempotency & $O(\log N)$ Cursor Pagination | Completed |
| `docs/03-scaling-and-ha.md` | Horizontal Scaling, Diminishing Returns, Elasticity & Availability Nines | Planned |
| `docs/04-caching-cdn-and-global.md` | Cache-Aside, Sliding vs. Fixed TTL, Stampede Protection & Edge CDNs | Planned |
| `docs/05-db-acid-cap-replication.md` | ACID, WAL Replication, CAP Theorem & Partitioning vs. Sharding | Planned |

```

---