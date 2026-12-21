# PulseStream Engine — Progress & Audit Ledger (`PROGRESS.md`)

Living status tracker read at the start of every session alongside `docs/PLAN.md` (per root `AGENTS.md`).

---

## Next Session Handoff (Cross-PC Resume Point)
- **Where we stopped (`2026-12-21`):** Completed **Task A.0** on branch `chore/settings` (`src/config.py` with `pydantic-settings` + `parse_replica_urls()`, expanded `.env.example`, added `pydantic-settings`/`ruff`/`mypy` to `pyproject.toml`, and fixed `tests/test_distributed.py` imports; `25/25` tests passing, `ruff check src tests` clean).
- **To resume on another PC:**
  ```bash
  git fetch origin
  git checkout chore/settings
  git pull origin chore/settings
  uv sync
  ```
  *(Ensure local `.env` exists from `.env.example` since `.env` is gitignored.)*
- **Exact first steps when resuming:**
  1. **Architecture walkthrough (`src/` request-flow review):** Walk through the core files in request order, one step at a time, before modifying production logic:
     - Step 1: `src/main.py` + `src/config.py` (boot, settings, CORS, exception handling, `/health`)
     - Step 2: `src/models/schemas.py` + `src/routers/comments.py` (validation, DI, telemetry headers)
     - Step 3: `src/dal/router.py` (`DatabaseRouter` + `CacheAsideCoordinator`)
     - Step 4: `src/controllers/comments.py` (indexes, `bisect` pagination, cache versioning, `ContextVar`)
     - Step 5: `src/distributed/` (`snowflake.py`, `consistent_hash.py`, `quorum_simulator.py`)
  2. **Task A.1 (Builder implements in mentor mode):** Branch `feat/a1-node-id` (after merging `chore/settings` to `main` or off `chore/settings`) and unify strict numeric `NODE_ID` (`0..1023`, no `% 1024` wrap) across `CommentController` and `GET /health`, followed by the Snowflake bit-packing quiz.

---

## Phase Checklist

### Phase 0 — Git History Rebuild & Repo Hygiene
- [x] Back up pre-rewrite refs, bundle, and full workspace zip locally
- [x] Rebuild clean Stage 1–3 history on `main` and scrub stray comments from `src/main.py`
- [x] Add `.gitattributes` (LF normalization) and fix `.gitignore`
- [x] Remove `src/pulsestream_engine/` stub and unused `httpx2` dependency
- [x] Move `AGENTS.md` to repo root and track `benchmarks/`
- [x] Refresh `README.md` and create `docs/PLAN.md` + `docs/PROGRESS.md`

### Phase A — Close Sprint 3
- [x] **A.0:** `src/config.py` (`pydantic-settings`), `.env.example`, `ruff` & `mypy` setup
- [ ] **A.1:** Unify strict numeric `NODE_ID` (`0..1023`) across controller and `/health`
- [ ] **A.2:** Move `_db_node_var` and `_cache_status_var` to module scope
- [ ] **A.3:** Add per-key generation counter and `max_ttl` cap to `CacheAsideCoordinator`
- [ ] **A.4:** Attach telemetry headers on `PATCH` `422` error path
- [ ] **A.5:** Write `tests/test_dal_and_cache.py` (routing, failover, `503`, TTL, race rejection, hit ratio)
- [ ] **A.6:** Add `scripts/export_openapi.py` (`openapi.yaml`) and GitHub Actions CI
- [ ] **A.7:** Write ADRs `04-caching-cdn-and-global.md` and `05-db-acid-cap-replication.md`

### Phase B — PostgreSQL + Redis Persistence
- [ ] **B.0:** `psycopg_pool` dependency & Redis `allkeys-lru` Compose config
- [ ] **B.1:** `CommentRepository` / `CacheCoordinator` protocols + `InMemoryCommentRepository`
- [ ] **B.2:** `infra/migrations/0001_init.sql` + `scripts/migrate.py`
- [ ] **B.3:** `PostgresCommentRepository` + `PoolRegistry` lifespan wiring
- [ ] **B.4:** `RedisCache` (`orjson`, `INCR` versions, `GETEX` sliding TTL + `max_ttl`, generation-safe write)
- [ ] **B.5:** `/api/v1/posts` endpoints + `author_name` + unknown-post `404`
- [ ] **B.6:** Per-IP Redis sliding-window write rate limiting (`429` + `Retry-After`)
- [ ] **B.7:** Storage/cache backend factory + `-m integration` pytest fixtures
- [ ] **B.8:** Dual-backend integration & replica-lag test suite
- [ ] **B.9:** Two-node statelessness proof (`:8001` + `:8002`)
- [ ] **B.10:** Cluster topology (`GET /api/v1/cluster/topology` + WAL lag) & admin-gated live node control API (`src/routers/cluster.py`)

### Phase C & Phase D (Milestones)
- [ ] **Phase C:** WebSockets + Redis Pub/Sub, Strawberry GraphQL + DataLoaders, `moderation.proto` gRPC service, and decoupled Audience-as-a-Node Live Talk WS engine (`ws/demo/node`, `ws/demo/observer`)
- [ ] **Phase D:** `Dockerfile`, 3-node Nginx cluster (`proxy_cache_lock`), `p50`/`p95`/`p99` load benchmarks, Multi-PC friend join scripts, ADR `03`, HTTPS deployment guide, and `docs/07-live-talk-demo-playbook.md`

---

## Audit & Bug Ledger

| # | Component | Issue | Status |
| :--- | :--- | :--- | :--- |
| 1 | `dal/router.py` | `while self._lock:` infinite loop instead of `with self._lock:` | **Fixed** |
| 2 | `dal/router.py` | `invalidate_prefix` wiped entire cache instead of matching prefix | **Fixed** |
| 3 | `dal/router.py` | Non-positive `ttl <= 0` silently fell back to `default_ttl` | **Fixed** |
| 4 | `controllers/comments.py` | Cache hits still invoked `DatabaseRouter` | **Fixed** (cache-first) |
| 5 | `controllers/comments.py` | Shared instance attributes corrupted telemetry across concurrent requests | **Fixed** (`ContextVar`) |
| 6 | `controllers/comments.py` | `strong_consistency` `invalidate()` + `get_or_set()` race window | **Fixed** (`cache.set()` + `REFRESH`) |
| 7 | `controllers/comments.py` | `query_comments(post_id, user_id)` returned replies inconsistently | **Fixed** |
| 8 | `controllers/comments.py` | `patch_comment` mutated before checking `ALLOWED_PATCH_FIELDS` | **Fixed** |
| 9 | `controllers/comments.py` | `defaultdict` version counter memory leak on nonexistent IDs | **Fixed** |
| 10 | `controllers/comments.py` | Unsynchronized `_insert_sorted` & `limit=0` full scan | **Fixed** |
| 11 | `controllers/comments.py` | Orphaned descendant replies after parent `DELETE` | **Fixed** (BFS cascade) |
| 12 | `controllers/comments.py` | Cached `CommentResponse` list aliasing across callers | **Fixed** (`model_copy()`) |
| 13 | `main.py` / `comments.py` | `NODE_ID` type clash (`"node-1"` string vs `0..1023` int) & `% 1024` silent wrap | **Open (Phase A.1)** |
| 14 | `main.py` | `CORSMiddleware` and `DatabaseUnavailableError` -> `503` handler | **Fixed** |
| 15 | `routers/comments.py` | `404` `HTTPException` dropped telemetry headers (`PATCH` `422` still open) | **404 Fixed / 422 Open (Phase A.4)** |
| 16 | `controllers/comments.py` | `ContextVar` instantiated per `__init__` instead of module scope | **Open (Phase A.2)** |
| 17 | `dal/router.py` | Slow stale loader overwriting `invalidate()`/`set()` & unbounded sliding TTL | **Open (Phase A.3)** |
| 18 | `tests/test_idempotency.py` | `ImportError` on removed module-global `controller` | **Fixed** (per-test fixtures) |
| 19 | Multi-node storage | Process-local `_store` and version dicts not shared across API containers | **Planned (Phase B)** |
| 20 | `tests/test_distributed.py` | Line 98 imports `distributed.consistent_hash` without `src.` prefix (fails on fresh `.venv` with `package = false`) | **Fixed (Phase A.0)** |

---

## Session Log

| Date | Summary |
| :--- | :--- |
| `2026-12-20` | Audited repo vs. `project_desc_1/2`, verified `25/25` tests passing (`2.46 ms` ASC / `1.64 ms` DESC on 1M benchmark), locked architectural decisions `D1–D9`, and rebuilt clean git history (`Phase 0`). |
| `2026-12-21` | Added Decision `D10` (Dual Live-Demo Architecture: Multi-PC Lab Mode + Audience QR-Code WebSocket Talk Mode + Live Talk Playbook) across Phases A–D in `PLAN.md` and `PROGRESS.md`. |
| `2026-12-21` | Completed Task A.0 on `chore/settings` (`Settings` with `pydantic-settings`, `.env.example`, `ruff`/`mypy` setup, and `test_distributed.py` import fix; `25/25` tests passing). |

---

## Quiz Log

| Task | Concept Quizzed | Outcome |
| :--- | :--- | :--- |
| *(Pending A.1)* | *Snowflake `NODE_ID` bit-packing & why silent modulo wrapping risks cross-node ID collisions* | — |
