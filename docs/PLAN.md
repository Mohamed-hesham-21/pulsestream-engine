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
| **D9** | **Quality gates:** Short-lived feature branches merged via PRs into `main`, gated by GitHub Actions CI (`ruff` lint/format check, unit tests, PG+Redis integration job, and non-blocking `mypy`). |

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
- **B.3 (Builder SQL / Mentor lifespan pool wiring):** Implement `PostgresCommentRepository` + `PoolRegistry` (keyset pagination, atomic reply insert, CTE + FK cascade delete returning deleted IDs, `psycopg.OperationalError` -> `DatabaseUnavailableError`).
- **B.4 (Builder):** Implement `RedisCache` (`orjson`, atomic `INCR` post/reply version keys, `GETEX` sliding TTL with `max_ttl` cap, generation-safe write via Lua CAS or `WATCH/MULTI`).
- **B.5 (Builder):** Add `posts` domain (`POST /api/v1/posts`, `GET /api/v1/posts`, `GET /api/v1/posts/{post_id}`), `author_name` on comments, and `404` when commenting on an unknown post.
- **B.6 (Builder):** Per-IP Redis sliding-window rate limiter on write endpoints (`429` + `Retry-After`).
- **B.7 (Mentor):** Lifespan backend factory (`STORAGE_BACKEND=memory|postgres`, `CACHE_BACKEND=memory|redis`) and `tests/conftest.py` integration fixtures (`-m integration`).
- **B.8 (Builder):** Parametrized behavioral tests across memory & PG/Redis + replica-lag vs. `strong_consistency=true` tests.
- **B.9 (Joint):** Two-node statelessness verification (`NODE_ID=1` on `:8001`, `NODE_ID=2` on `:8002` sharing PG + Redis).

### Phase C — Multi-Protocol Layer (Milestone)
- Real-time WebSockets (`ws/posts/{post_id}`) with Redis Pub/Sub fan-out.
- Strawberry GraphQL (`POST /graphql`) with DataLoaders to eliminate N+1 queries.
- Internal gRPC moderation contract (`proto/moderation.proto`) + service with deadline and fail-open/fail-closed ADR analysis.

### Phase D — Cluster, Benchmarks & Public Launch (Milestone)
- Multi-stage `Dockerfile` + 3 stateless API nodes behind Nginx (`proxy_cache_lock on`, `X-Served-By`, WebSocket upgrade, trusted `X-Forwarded-For`).
- Comparative benchmarks (`benchmarks/bench_engine.py`, `benchmarks/load_test.js`) recording single-node vs. 3-node cluster `p50`/`p95`/`p99`.
- Write `docs/03-scaling-and-ha.md` and VPS + Caddy HTTPS/WSS deployment guide.
