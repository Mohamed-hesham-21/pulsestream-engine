# PulseStream Engine

A high-throughput, distributed discussion and comments backend built with **Python 3.12** and **FastAPI**.

PulseStream Engine bridges distributed systems engineering from first principles with production backend design: combining 64-bit Snowflake ID generation, consistent hashing, tunable quorum consensus modeling, $O(\log N)$ cursor pagination, primary/replica database routing, and cache-aside coordination on a path toward full **PostgreSQL 16 + Redis 7** persistence, multi-protocol delivery (REST, WebSockets, GraphQL, gRPC), and multi-node horizontal scaling.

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
│          Redis 7           │         │  PostgreSQL 16 Primary +   │
│  • Shared cache-aside TTL  │         │  WAL Streaming Replica     │
│  • O(1) INCR version keys  │         │  • HASH(post_id) partitions│
│  • WebSocket Pub/Sub bus   │         │  • Composite B-tree indexes│
└────────────────────────────┘         └────────────────────────────┘
```

---

## Core Engineering Pillars

### 1. Distributed Systems Core (`src/distributed/`)
* **64-bit Snowflake ID Generator (`snowflake.py`):** Mints time-ordered, globally unique 64-bit IDs combining a millisecond timestamp, a 10-bit `node_id` (`0..1023`), and a 12-bit per-millisecond sequence number (`0..4095`). Enables decentralized ID generation across multiple API nodes without centralized sequence locks.
* **Consistent Hash Ring (`consistent_hash.py`):** 128-bit MD5 ring with virtual nodes for balanced shard placement and minimal key remapping ($\approx 1/N$) during cluster scale-out or scale-in.
* **Quorum Consensus Simulator (`quorum_simulator.py`):** Configurable $(N, R, W)$ quorum model demonstrating strong consistency ($R + W > N$) versus high-availability configurations ($R + W \le N$).

### 2. High-Throughput Pagination & Indexing (`src/controllers/comments.py`)
* **$O(\log N)$ Cursor Pagination:** Eliminates $O(N)$ `OFFSET` scans by seeking directly to `cursor_id` via binary search (`bisect_right` for `asc`, `bisect_left - 1` for `desc`).
* **Secondary Indexes:** Maintains sorted `_post_index` (top-level comments), `_user_index` (all user comments and replies), `_reply_index` (per-parent reply threads), and `_all_ids` under a thread-safe lock.
* **Controlled Mutations:** Whitelisted `PATCH` fields (`content`, `is_pinned`) protect secondary indexes from silent corruption; `PUT` re-indexes `_user_index` atomically on ownership transfer; `DELETE` performs tombstone removal with iterative BFS cascade to descendant replies ($O(1)$ for leaf comments, $O(1 + K)$ for $K$ replies).

### 3. Data Access Layer & Caching (`src/dal/router.py`)
* **Primary / Standby / Replica Routing (`DatabaseRouter`):**
  * Routes all `WRITE` operations and `strong_consistency=True` reads to `primary`.
  * Balances standard `READ` traffic round-robin across healthy replicas, with configurable fallback to `primary` if all replicas are down, raising `DatabaseUnavailableError` (`503 Service Unavailable`) when no healthy node can serve the operation.
  * Supports standby promotion (`failover_to_standby`), split-brain-safe recovery (`rejoin_as_replica`), and replica health transitions (`mark_replica_down`, `heal_replica`).
* **Cache-Aside Coordination (`CacheAsideCoordinator`):**
  * Cache-first read path: cache `HIT` bypasses database routing completely (`X-DB-Node: cache`).
  * Uses `time.monotonic()` for clock-safe TTL expiration and releases the internal lock while executing `loader_fn()` so slow database queries never stall concurrent cache hits.
  * Uses $O(1)$ versioned keys (`comments:post:{post_id}:v{version}:...`) to invalidate paginated feeds without $O(N)$ prefix scans.
  * Returns cloned Pydantic responses (`model_copy()`) to prevent cross-request mutation of cached objects.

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

## Performance Benchmarks

### 1,000,000-Comment Cursor Pagination Benchmark (`tests/test_idempotency.py`)
Seeds **1,000,000 chronological comments** onto a single post and executes HTTP cursor pagination jumping directly to **depth 500,000** (`limit=20`):

| Operation | Dataset Size | Seek Depth | Complexity | Measured | Target SLA |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `GET /posts/{id}/comments?sort=asc` | 1,000,000 | 500,000 | $O(\log N)$ | `~2.5 ms` | `< 15 ms` |
| `GET /posts/{id}/comments?sort=desc` | 1,000,000 | 500,000 | $O(\log N)$ | `~1.6 ms` | `< 15 ms` |

---

## Repository Structure

```text
pulsestream-engine/
├── AGENTS.md                        # Workspace mentor & code-review guidelines
├── docker-compose.yml               # PostgreSQL 16 Primary + WAL Replica + Redis 7
├── pyproject.toml                   # uv / Python 3.12 dependencies & pytest config
├── src/
│   ├── main.py                      # FastAPI app, lifespan, CORS, 503 handler, /health
│   ├── config.py                    # Environment configuration (pydantic-settings in Phase A)
│   ├── distributed/
│   │   ├── snowflake.py             # 64-bit Snowflake ID generator
│   │   ├── consistent_hash.py       # 128-bit MD5 consistent hash ring
│   │   └── quorum_simulator.py      # CAP / tunable quorum consensus simulator
│   ├── dal/
│   │   └── router.py                # DatabaseRouter & CacheAsideCoordinator
│   ├── models/
│   │   └── schemas.py               # Pydantic v2 request/response schemas
│   ├── controllers/
│   │   └── comments.py              # CommentController (routing, caching, pagination, indexing)
│   └── routers/
│       └── comments.py              # /api/v1 REST endpoints + telemetry headers
├── infra/
│   ├── primary-init.sh              # PostgreSQL replication role & pg_hba setup
│   ├── replica-entrypoint.sh        # pg_basebackup streaming replica bootstrap
│   └── schema.sql                   # Initial hash-partitioned table DDL (migrating in Phase B)
├── proto/
│   └── moderation.proto             # [Phase C] Internal gRPC moderation service contract
├── nginx/
│   └── nginx.conf                   # [Phase D] Load balancer & proxy_cache_lock config
├── benchmarks/
│   ├── bench_engine.py              # Core primitives & pagination micro-benchmarks
│   └── load_test.js                 # k6 high-concurrency HTTP workload
├── tests/
│   ├── test_distributed.py          # Snowflake, consistent hashing & quorum tests
│   ├── test_consistency_quorum.py   # CAP theorem & replication lag test suite
│   └── test_idempotency.py          # REST semantics, telemetry & 1M cursor benchmark
└── docs/
    ├── PLAN.md                      # Living engineering roadmap & phase specifications
    ├── PROGRESS.md                  # Progress checklist, audit ledger & session log
    ├── 01-api-paradigms-and-rest.md # ADR 01: API paradigms, REST & HTTP idempotency
    ├── 02-mvc-and-three-tier.md     # ADR 02: MVC, three-tier architecture & indexing
    └── 06-nosql-hashing-quorums.md  # ADR 06: Snowflake IDs, consistent hashing & quorums
```

---

## Local Development & Quickstart

### Prerequisites
* Python 3.12+
* [`uv`](https://docs.astral.sh/uv/) package manager
* Docker Compose (for PostgreSQL primary/replica + Redis infrastructure)

### Setup & Run
```bash
# 1. Install dependencies
uv sync

# 2. Start the development server
uv run uvicorn src.main:app --reload --port 8000

# 3. Open interactive OpenAPI docs: http://127.0.0.1:8000/docs
```

### Run Test Suite
```bash
uv run pytest -v -s
```

### Example Requests
```bash
# Health check
curl http://127.0.0.1:8000/health

# Create a comment (writes to primary, invalidates post version)
curl -i -X POST http://127.0.0.1:8000/api/v1/posts/1/comments \
  -H "Content-Type: application/json" \
  -d '{"user_id": 42, "content": "Hello PulseStream!"}'

# 1st read -> X-Cache-Status: MISS, X-DB-Node: replica-1
curl -i "http://127.0.0.1:8000/api/v1/posts/1/comments?limit=20&sort=asc"

# 2nd read -> X-Cache-Status: HIT, X-DB-Node: cache
curl -i "http://127.0.0.1:8000/api/v1/posts/1/comments?limit=20&sort=asc"

# Strong consistency read -> X-Cache-Status: REFRESH, X-DB-Node: primary-dsn
curl -i "http://127.0.0.1:8000/api/v1/posts/1/comments?strong_consistency=true"
```

---

## Roadmap & Status

### Completed
- [x] **Sprint 1:** 64-bit Snowflake IDs, MD5 Consistent Hash Ring, Tunable Quorum Consensus simulator, unit tests, and ADR `06`.
- [x] **Sprint 2:** Versioned `/api/v1` REST API, Pydantic v2 contracts, secondary indexes, REST idempotency suite, 1M-record $O(\log N)$ cursor benchmark, and ADRs `01` & `02`.
- [x] **Infrastructure Baseline:** Docker Compose topology for PostgreSQL 16 Primary + WAL streaming replica + Redis 7.
- [x] **Sprint 3 Core:** Thread-safe `DatabaseRouter`, `CacheAsideCoordinator`, cache-first `CommentController` with $O(1)$ versioned invalidation, lifespan wiring, `CORSMiddleware`, `503` handler, and `X-DB-Node` / `X-Cache-Status` headers (including `404` responses).

### Phase A — Close Sprint 3 (In Progress)
- [ ] Centralize typed config in `src/config.py` (`pydantic-settings`) and unify numeric `NODE_ID` (`0..1023`).
- [ ] Move `ContextVar` instances to module scope and preserve telemetry headers on `PATCH` `422`.
- [ ] Add per-key cache generation counter (rejecting stale slow loads) and absolute `max_ttl` cap.
- [ ] Add `tests/test_dal_and_cache.py`, `openapi.yaml` export script, `ruff`/`mypy` checks, and GitHub Actions CI.
- [ ] Write ADRs `04-caching-cdn-and-global.md` and `05-db-acid-cap-replication.md`.

### Phase B — Production Persistence (PostgreSQL + Redis)
- [ ] Extract `CommentRepository` & `CacheCoordinator` protocols while preserving `InMemoryCommentRepository` for fast unit tests and 1M bisect benchmarks.
- [ ] Numbered SQL migrations + `psycopg` 3 connection pools (`PoolRegistry`) against `HASH(post_id)` partitioned `comments` (with composite self-FK `(post_id, parent_comment_id) -> comments(post_id, comment_id) ON DELETE CASCADE`) and `posts` tables.
- [ ] `RedisCache` with `orjson` serialization, atomic `INCR` version keys, `GETEX` sliding TTL, and per-IP sliding-window write rate limiting.
- [ ] `/api/v1/posts` endpoints, integration test suite, and multi-node statelessness verification.

### Phase C — Multi-Protocol Delivery
- [ ] Real-time WebSockets (`ws/posts/{post_id}`) backed by Redis Pub/Sub.
- [ ] Strawberry GraphQL (`POST /graphql`) with DataLoaders.
- [ ] Internal gRPC moderation service (`proto/moderation.proto`).

### Phase D — Multi-Node Cluster, Benchmarks & Deployment
- [ ] Multi-stage `Dockerfile` + 3 stateless API containers behind Nginx (`proxy_cache_lock on`).
- [ ] Comparative single-node vs. 3-node cluster benchmarks (`p50`/`p95`/`p99`) and ADR `03-scaling-and-ha.md`.
- [ ] Public HTTPS/WSS deployment ready for a live frontend client.

---

## Architecture Decision Records (ADRs)

| ADR | Topic | Status |
| :--- | :--- | :--- |
| `docs/01-api-paradigms-and-rest.md` | API Paradigms, RESTful URL Design & HTTP Idempotency | Completed |
| `docs/02-mvc-and-three-tier.md` | Three-Tier MVC, Secondary Indexing & $O(\log N)$ Cursor Pagination | Completed |
| `docs/03-scaling-and-ha.md` | Horizontal Scaling, Diminishing Returns, Elasticity & Availability Nines | Planned (Phase D) |
| `docs/04-caching-cdn-and-global.md` | Cache-Aside, Sliding vs. Fixed TTL, Generation Counters & Edge CDNs | Planned (Phase A) |
| `docs/05-db-acid-cap-replication.md` | ACID, WAL Replication, CAP Theorem & Hash Partitioning | Planned (Phase A) |
| `docs/06-nosql-hashing-quorums.md` | 64-Bit Snowflake IDs, Consistent Hashing & Quorum Consensus | Completed |
