# PulseStream Engine — Engineering Roadmap (`PLAN.md`)

Living technical plan read at the start of every session alongside `docs/PROGRESS.md` (per root `AGENTS.md`).

---

## Architectural Decisions

| ID | Decision |
| :--- | :--- |
| **D1** | **Hybrid mentor ownership:** Builder implements core distributed/application logic (DAL, controller, cache concurrency, SQL queries, Redis cache, rate limiter, WebSockets, tests, ADRs); Mentor scaffolds infra/boilerplate (settings, migration runner, Docker, nginx, CI, scripts), reviews code, explains failure modes, and quizzes after each task. |
| **D2** | **Partitioned schema + composite self-FK:** Keep `comments` partitioned by `HASH (post_id)` (4 partitions) and add `posts`. Enforce reply integrity and cascade deletion in PostgreSQL via composite self-FK `FOREIGN KEY (post_id, parent_comment_id) REFERENCES comments (post_id, comment_id) ON DELETE CASCADE` (`MATCH SIMPLE`), using an in-transaction recursive CTE before `DELETE` to collect descendant IDs for cache invalidation. |
| **D3** | **First-principles SQL:** Raw `psycopg` 3 + `psycopg_pool` + numbered SQL migrations (`infra/migrations/`). No ORM. |
| **D4** | **Concurrency model:** Plain sync `def` FastAPI routes + sync connection pools + sync `redis-py` running in FastAPI's worker threadpool; introduce `async def` + `redis.asyncio` selectively for WebSockets in Phase C. |
| **D5** | **Public identity & abuse control:** Anonymous authoring (`author_name` + client-supplied `user_id`), protected on write routes by per-IP Redis sliding-window rate limiting (`429 Too Many Requests` + `Retry-After`). |
| **D6** | **Repository scope:** Backend-only repository with CORS configured (`expose_headers=["X-DB-Node", "X-Cache-Status"]`); frontend lives in a separate repo in Phase D. |
| **D7** | **Dual storage/cache adapters:** Keep `InMemoryCommentRepository` and in-memory `CacheAsideCoordinator` behind `Protocol` interfaces so unit tests and the 1M-row bisect benchmark stay sub-second, while production runs on `PostgresCommentRepository` + `RedisCache`. |
| **D8** | **Repository hygiene:** Non-package service layout (`[tool.uv] package = false`), LF line-ending normalization via `.gitattributes`, generated `openapi.yaml`, and root `AGENTS.md`. |
| **D9** | **Quality gates & commit style:** Short-lived feature branches (`chore/settings`, `feat/a1-node-id`, …) merged via PRs into `main`, gated by GitHub Actions CI (`ruff` lint/format check, unit tests, PG+Redis integration job, and non-blocking `mypy`). Commit messages strictly follow `<type>(<scope>): <lowercase verb phrase>` (with concise `- Verb ...` bullets only when multi-part — no emojis, em-dashes, or AI boilerplate). |
| **D10** | **Dual live-demo architecture (decoupled from core storage):** Support two interactive demo modes without polluting core production layers: (1) **Multi-PC Lab Mode** — named Postgres replica nodes (`label=dsn`), read-only `GET /api/v1/cluster/topology`, admin-token-gated live node control (`ENABLE_LIVE_DEMO=true` + `X-Demo-Admin-Token`), and 1-command friend-PC join scripts; (2) **Live Audience Talk Mode** — a decoupled Phase C WebSocket module (`ws/demo/node`, `ws/demo/observer`) where audience phones/laptops join via QR code over outbound WSS (bypassing conference Wi-Fi isolation) as virtual nodes backed by our real `ConsistentHashRing`, `QuorumCluster`, `DatabaseRouter`, and `SnowflakeGenerator`. |

---

## Detailed Specifications (Phases A & B)

### Phase A.0 — `Settings` Specification (`src/config.py`)
`pydantic-settings` `BaseSettings` exposed via cached `get_settings()`:
- `env`: `Literal["development", "test", "production"] = "development"`
- `node_id`: `int = Field(default=1, ge=0, le=1023)` (strictly validated `0..1023`, no silent `% 1024` wrap)
- `node_label`: `str | None = None` (optional friendly node name for `/health` and multi-PC demos)
- `region`: `str = "us-east-2a"`
- `cors_origins`: comma-separated / list (`http://localhost:3000`, `http://localhost:5173`)
- `cache_ttl_seconds`: `float = 30.0`, `cache_max_ttl_seconds`: `float = 300.0`
- `database_primary_url`: `str`, `database_replica_urls`: `list[str]` (accepts plain DSNs or optional `label=dsn` pairs like `omar-replica=postgresql://...`, defaulting to `replica-1`, `replica-2`, …), `redis_url`: `str`
- `storage_backend`: `Literal["memory", "postgres"] = "memory"`
- `cache_backend`: `Literal["memory", "redis"] = "memory"`
- `enable_live_demo`: `bool = False`, `demo_admin_token`: `str | None = None` (gates live cluster mutation endpoints and Phase C audience talk WebSockets; disabled by default)

### Phase A — Review & Quiz Checkpoints
- **Review focus:** Generation-counter invariant (*"a value loaded before an invalidation or `set()` can never overwrite cache after it"*); deterministic test timing (injectable clock + `threading.Event`, zero `time.sleep` races).
- **Quizzes:** (1) Why `NODE_ID % 1024` silently risks Snowflake collisions across nodes; (2) Why `ContextVar` instead of `threading.local()` under `anyio`/FastAPI threadpools; (3) Stale load after `invalidate()` vs. slow replica load overwriting `strong_consistency` `set()`, and why one per-key generation counter solves both; (4) What worst-case failure mode `max_ttl` bounds on sliding TTL.

### Phase B — Target Layering & Boundary Rule
```mermaid
flowchart TD
    R["routers/ (comments, posts)"] --> C["controllers/ (CommentController, PostController)"]
    C --> CA["CacheCoordinator protocol"]
    C --> REPO["CommentRepository / PostRepository protocols"]
    C --> DR["DatabaseRouter (picks node NAME)"]
    CA --> MEMC["InMemoryCache (CacheAsideCoordinator)"]
    CA --> RC["RedisCache"]
    REPO --> MEMR["InMemoryCommentRepository (dicts + bisect)"]
    REPO --> PGR["PostgresCommentRepository"]
    PGR --> PR["PoolRegistry: node name -> psycopg ConnectionPool"]
    DR -.-> PR
```
- **Layer boundary rule:** Controllers own orchestration (Snowflake ID minting, cache keys, version counters, consistency policy, `ContextVar` telemetry). Repositories own storage only and know nothing about caching. `DatabaseRouter` continues returning a logical **node name** (`primary`, `replica-1`, …), and `PoolRegistry` resolves that name to a `psycopg_pool.ConnectionPool`, keeping `X-DB-Node` telemetry intact.

### Phase B.1 — `CommentRepository` Contract (Signatures Only — Builder Implements)
```python
class CommentRepository(Protocol):
    def insert(self, conn: Conn, record: CommentRecord) -> None: ...
    def get(self, conn: Conn, comment_id: int) -> CommentRecord | None: ...
    def page_top_level(
        self, conn: Conn, post_id: int, cursor_id: int | None, sort: SortOrder, limit: int
    ) -> list[CommentRecord]: ...
    def page_replies(
        self, conn: Conn, parent_id: int, cursor_id: int | None, sort: SortOrder, limit: int
    ) -> list[CommentRecord]: ...
    def query(
        self,
        conn: Conn,
        post_id: int | None,
        user_id: int | None,
        cursor_id: int | None,
        sort: SortOrder,
        limit: int,
    ) -> list[CommentRecord]: ...
    def replace(self, conn: Conn, comment_id: int, fields: CommentReplace) -> CommentRecord | None: ...
    def patch(self, conn: Conn, comment_id: int, updates: dict[str, Any]) -> CommentRecord | None: ...
    def delete_cascade(self, conn: Conn, comment_id: int) -> list[int]: ...  # returns all deleted IDs
```

### Phase B.2 — PostgreSQL Schema Specification (`infra/migrations/0001_init.sql`)
- **`posts`** (unpartitioned): `post_id BIGINT PRIMARY KEY` (Snowflake), `title VARCHAR(200) NOT NULL`, `body TEXT NOT NULL`, `author_name VARCHAR(64) NOT NULL`, `created_at_ms BIGINT NOT NULL`.
- **`comments`** (`PARTITION BY HASH (post_id)`, 4 partitions `comments_p0..p3`):
  - `comment_id BIGINT NOT NULL` (Snowflake)
  - `post_id BIGINT NOT NULL REFERENCES posts(post_id) ON DELETE CASCADE`
  - `parent_comment_id BIGINT NULL`
  - `user_id BIGINT NOT NULL`
  - `author_name VARCHAR(64) NOT NULL`
  - `content TEXT NOT NULL CHECK (length(content) BETWEEN 1 AND 2000)`
  - `is_pinned BOOLEAN NOT NULL DEFAULT FALSE`
  - `created_at_ms BIGINT NOT NULL`, `updated_at_ms BIGINT NULL`
  - `PRIMARY KEY (post_id, comment_id)`
  - `FOREIGN KEY (post_id, parent_comment_id) REFERENCES comments (post_id, comment_id) ON DELETE CASCADE` (`MATCH SIMPLE`)
- **Indexes:**
  1. `(post_id, comment_id) WHERE parent_comment_id IS NULL` — top-level keyset seek (`comment_id > :cursor` ASC / `< :cursor` DESC)
  2. `(parent_comment_id, comment_id) WHERE parent_comment_id IS NOT NULL` — reply keyset seek
  3. `(user_id, comment_id)` — user history feed
  4. `(comment_id)` — point lookup `GET /comments/{id}` without `post_id` (scans partitions' indexes; trade-off documented in ADR `05`)

### Phase B — Review & Quiz Checkpoints
- **Review focus:** Transaction boundaries (reply parent lookup + insert; recursive-CTE descendant ID collection + `DELETE` in one transaction), parameterized SQL only, pool exhaustion & `psycopg.OperationalError -> DatabaseUnavailableError -> 503`, and **cache invalidation strictly after DB commit**.
- **Quizzes:** (1) Why single-column self-FK fails on `HASH(post_id)` partitions while composite `(post_id, parent_comment_id)` works; (2) Invalidate-before-commit vs. after-commit race; (3) Why Redis `INCR` makes versioned keys safe across stateless nodes; (4) `GETEX` sliding TTL vs. `max_ttl`; (5) Fixed-window vs. sliding-window rate limiting.

---

## Phase Breakdown

### Phase 0 — Git History Rebuild & Repo Hygiene (Completed)
- Regroup historical work cleanly, scrub stray comments from `src/main.py`, split Sprint 3 hardening into logical commits, normalize LF endings, remove `pulsestream_engine` stub and `httpx2`, track `benchmarks/` and root `AGENTS.md`, refresh `README.md`, and establish `docs/PLAN.md` + `docs/PROGRESS.md`.

### Phase A — Close Sprint 3 Baseline
- **A.0 (Mentor):** `src/config.py` with `pydantic-settings` (`Settings`, `get_settings()`), `.env.example` expansion, `ruff` & `mypy` dev dependencies.
- **A.1 (Builder):** Unify `NODE_ID` (`0..1023` strict validation, no silent `% 1024` wrap) across `CommentController` and `GET /health`.
- **A.2 (Builder):** Move `_db_node_var` and `_cache_status_var` `ContextVar`s from `__init__` to module scope.
- **A.3 (Builder):** Harden `CacheAsideCoordinator` with a per-key generation counter (rejecting stale slow loads after `invalidate()`/`set()`) and an absolute `max_ttl` cap on sliding TTL.
- **A.4 (Builder):** Preserve telemetry headers on `PATCH` `422` responses in `src/routers/comments.py`.
- **A.5 (Builder):** Add `tests/test_dal_and_cache.py` (replica round-robin, down/heal, primary fallback, standby promotion & split-brain rejoin guards, HTTP `503`, deterministic clock TTL + `max_ttl`, deterministic stale-loader race rejection via `threading.Event`, `>80%` hit ratio, `MISS -> HIT -> REFRESH`).
- **A.6 (Mentor):** `scripts/export_openapi.py` (`openapi.yaml` export) + `.github/workflows/ci.yml`.
- **A.7 (Builder, Mentor outline/review):** Write `docs/04-caching-cdn-and-global.md` and `docs/05-db-acid-cap-replication.md`.

### Phase B — PostgreSQL + Redis Persistence
- **B.0 (Mentor):** Add `psycopg_pool`, configure Redis `maxmemory 256mb` + `allkeys-lru` in `docker-compose.yml`, update `.env.example`.
- **B.1 (Builder):** Extract `CommentRepository` & `CacheCoordinator` `Protocol`s and `InMemoryCommentRepository` with zero router regressions.
- **B.2 (Builder SQL / Mentor runner):** Write `infra/migrations/0001_init.sql` (`posts` + 4-way `HASH(post_id)` partitioned `comments` + composite self-FK + partial composite B-tree cursor indexes) and `scripts/migrate.py`.
- **B.3 (Builder SQL / Mentor lifespan pool wiring):** Implement `PostgresCommentRepository` + `PoolRegistry` (keyset pagination, atomic reply insert, CTE + FK cascade delete returning deleted IDs, `psycopg.OperationalError` -> `DatabaseUnavailableError`, named replica `label=dsn` mapping, and runtime `register_replica` / `unregister_replica` with safe pool cleanup).
- **B.4 (Builder):** Implement `RedisCache` (`orjson`, atomic `INCR` post/reply version keys, `GETEX` sliding TTL with `max_ttl` cap, generation-safe write via Lua CAS or `WATCH/MULTI`).
- **B.5 (Builder):** Add `posts` domain (`POST /api/v1/posts`, `GET /api/v1/posts`, `GET /api/v1/posts/{post_id}`), `author_name` on comments, and `404` when commenting on an unknown post.
- **B.6 (Builder):** Per-IP Redis sliding-window rate limiter on write endpoints (`429` + `Retry-After`).
- **B.7 (Mentor):** Lifespan backend factory (`STORAGE_BACKEND=memory|postgres`, `CACHE_BACKEND=memory|redis`) and `tests/conftest.py` integration fixtures (`-m integration`).
- **B.8 (Builder):** Parametrized behavioral tests across memory & PG/Redis + replica-lag vs. `strong_consistency=true` tests.
- **B.9 (Joint):** Two-node statelessness verification (`NODE_ID=1` on `:8001`, `NODE_ID=2` on `:8002` sharing PG + Redis).
- **B.10 (Builder):** Cluster topology & live lab control API (`src/routers/cluster.py`): read-only `GET /api/v1/cluster/topology` (active primary/standby/replicas, health state, router stats, cache hit ratio, and live Postgres `pg_stat_replication` WAL lag), plus admin-token-gated (`ENABLE_LIVE_DEMO=true` + `X-Demo-Admin-Token`) live replica attach/detach, down/heal, failover, and rejoin controls for multi-PC demos.

### Phase C — Multi-Protocol Layer (Milestone)
- Real-time WebSockets (`ws/posts/{post_id}`) with Redis Pub/Sub fan-out.
- Strawberry GraphQL (`POST /graphql`) with DataLoaders to eliminate N+1 queries.
- Internal gRPC moderation contract (`proto/moderation.proto`) + service with deadline and fail-open/fail-closed ADR analysis.
- **Decoupled Live Audience Talk Engine (`src/routers/cluster_demo.py`, gated by `enable_live_demo=True`):** Outbound WebSocket routes (`ws/demo/node?name=<label>` for QR-code audience phones/laptops + `ws/demo/observer` for the stage projector) supporting live switching between **Sharded Consistent Hash Ring + Quorum (`RF/W/R`)** mode and **Primary/Replica + Cache-Aside** mode—reusing `ConsistentHashRing`, `QuorumCluster`, `DatabaseRouter`, and `SnowflakeGenerator` with live key-migration metrics ($\approx 1/N$), per-device storage notifications, and automatic disconnect/Airplane-Mode failover.

### Phase D — Cluster, Benchmarks & Public Launch (Milestone)
- Multi-stage `Dockerfile` + 3 stateless API nodes behind Nginx (`proxy_cache_lock on`, `X-Served-By`, WebSocket upgrade, trusted `X-Forwarded-For`).
- Comparative benchmarks (`benchmarks/bench_engine.py`, `benchmarks/load_test.js`) recording single-node vs. 3-node cluster `p50`/`p95`/`p99`.
- Multi-PC LAN / Tailscale 1-command join scripts (`scripts/join-replica.sh`/`.ps1`, `scripts/join-api.sh`/`.ps1`) so friends' laptops can join a real cluster live.
- Write `docs/03-scaling-and-ha.md`, VPS + Caddy HTTPS/WSS deployment guide, and `docs/07-live-talk-demo-playbook.md` (4-act interactive talk script covering 1M cursor speed, real multi-PC WAL lag vs. strong consistency, QR-code audience cluster chaos, and 1-node vs. 3-node cluster load flex).
