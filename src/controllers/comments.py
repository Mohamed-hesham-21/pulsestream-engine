import bisect
import os
import threading
from collections import defaultdict, deque
from collections.abc import Callable
from contextvars import ContextVar
from typing import Any, Literal, TypedDict

from src.dal.router import CacheAsideCoordinator, DatabaseRouter
from src.distributed.snowflake import SnowflakeGenerator
from src.models.schemas import (
    CommentCreate,
    CommentPatch,
    CommentReplace,
    CommentResponse,
)

SortOrder = Literal["asc", "desc"]
ALLOWED_PATCH_FIELDS = frozenset({"content", "is_pinned"})
MAX_PAGE_LIMIT = 100


class CommentRecord(TypedDict):
    comment_id: int
    post_id: int
    user_id: int
    content: str
    parent_comment_id: int | None
    is_pinned: bool
    created_at_ms: int


class CommentController:
    def __init__(
        self,
        node_id: int | None = None,
        router: DatabaseRouter | None = None,
        cache: CacheAsideCoordinator | None = None,
    ) -> None:
        if node_id is None:
            env_node_id = os.getenv("NODE_ID")
            if env_node_id is not None and env_node_id.isdigit():
                node_id = int(env_node_id) % 1024
            elif os.getenv("ENV", "development").lower() == "production":
                raise RuntimeError("NODE_ID environment variable is required in production")
            else:
                node_id = os.getpid() % 1024

        if router is None:
            router = DatabaseRouter(
                primary_dsn="primary-dsn",
                replica_dsns=["replica-1", "replica-2"],
            )
        if cache is None:
            cache = CacheAsideCoordinator()

        self.id_gen = SnowflakeGenerator(node_id=node_id)
        self.router = router
        self.cache = cache

        # Instance-scoped per-request telemetry
        self._db_node_var: ContextVar[str | None] = ContextVar(
            f"pulsestream_db_node_{id(self)}", default=None
        )
        self._cache_status_var: ContextVar[str | None] = ContextVar(
            f"pulsestream_cache_status_{id(self)}", default=None
        )

        # Thread-safe store, indexes, and O(1) cache version counters
        self._lock = threading.Lock()
        self._store: dict[int, CommentRecord] = {}
        self._all_ids: list[int] = []
        self._post_index: dict[int, list[int]] = defaultdict(list)  # top-level comments only
        self._user_index: dict[int, list[int]] = defaultdict(list)  # top-level + replies
        self._reply_index: dict[int, list[int]] = defaultdict(list)
        self._post_cache_version: dict[int, int] = {}
        self._reply_cache_version: dict[int, int] = {}

    @property
    def last_db_node(self) -> str | None:
        return self._db_node_var.get()

    @property
    def last_cache_status(self) -> str | None:
        return self._cache_status_var.get()

    @staticmethod
    def _validate_pagination(sort: str, limit: int) -> None:
        if sort not in ("asc", "desc"):
            raise ValueError(f"Unsupported sort order: {sort!r}")
        if not 1 <= limit <= MAX_PAGE_LIMIT:
            raise ValueError(f"limit must be between 1 and {MAX_PAGE_LIMIT}")

    @staticmethod
    def _insert_sorted(id_list: list[int], comment_id: int) -> None:
        """Caller must hold self._lock."""
        if not id_list or comment_id >= id_list[-1]:
            id_list.append(comment_id)
        else:
            bisect.insort(id_list, comment_id)

    @staticmethod
    def _clone_cached(value: Any) -> Any:
        if isinstance(value, list):
            return [
                item.model_copy() if isinstance(item, CommentResponse) else item
                for item in value
            ]
        if isinstance(value, CommentResponse):
            return value.model_copy()
        return value

    def _route_read(self, strong_consistency: bool = False) -> str:
        node = self.router.get_connection(
            operation="READ", strong_consistency=strong_consistency
        )
        self._db_node_var.set(node)
        return node

    def _route_write(self) -> str:
        node = self.router.get_connection(operation="WRITE")
        self._db_node_var.set(node)
        return node

    def _get_post_version(self, post_id: int) -> int:
        with self._lock:
            return self._post_cache_version.get(post_id, 0)

    def _get_reply_version(self, parent_comment_id: int) -> int:
        with self._lock:
            return self._reply_cache_version.get(parent_comment_id, 0)

    def _cached_read(
        self,
        key: str,
        loader_fn: Callable[[], Any],
        strong_consistency: bool = False,
    ) -> Any:
        if strong_consistency:
            self._route_read(strong_consistency=True)
            value = loader_fn()
            self.cache.set(key, value)
            self._cache_status_var.set("REFRESH")
            return self._clone_cached(value)

        loaded_from_db = False

        def _tracked_loader() -> Any:
            nonlocal loaded_from_db
            loaded_from_db = True
            self._route_read(strong_consistency=False)
            return loader_fn()

        value = self.cache.get_or_set(key, _tracked_loader)
        if loaded_from_db:
            self._cache_status_var.set("MISS")
        else:
            self._cache_status_var.set("HIT")
            self._db_node_var.set("cache")

        return self._clone_cached(value)

    def _paginate_ids_locked(
        self,
        id_list: list[int],
        cursor_id: int | None = None,
        sort: SortOrder = "asc",
        limit: int = 20,
    ) -> list[CommentResponse]:
        """Caller must hold self._lock and validate sort/limit beforehand."""
        results: list[CommentResponse] = []
        if not id_list:
            return results

        if sort == "asc":
            start_idx = (
                bisect.bisect_right(id_list, cursor_id) if cursor_id is not None else 0
            )
            for idx in range(start_idx, len(id_list)):
                record = self._store.get(id_list[idx])
                if record is not None:
                    results.append(CommentResponse(**record))
                    if len(results) == limit:
                        break
        else:
            start_idx = (
                bisect.bisect_left(id_list, cursor_id) - 1
                if cursor_id is not None
                else len(id_list) - 1
            )
            for idx in range(start_idx, -1, -1):
                record = self._store.get(id_list[idx])
                if record is not None:
                    results.append(CommentResponse(**record))
                    if len(results) == limit:
                        break

        return results

    def create_comment(self, post_id: int, payload: CommentCreate) -> CommentResponse:
        self._route_write()

        comment_id = self.id_gen.next_id()
        timestamp = self.id_gen.decode(comment_id)["Timestamp"]
        record: CommentRecord = {
            "comment_id": comment_id,
            "post_id": post_id,
            "user_id": payload.user_id,
            "content": payload.content,
            "parent_comment_id": None,
            "is_pinned": False,
            "created_at_ms": timestamp,
        }

        with self._lock:
            self._store[comment_id] = record
            self._insert_sorted(self._all_ids, comment_id)
            self._insert_sorted(self._post_index[post_id], comment_id)
            self._insert_sorted(self._user_index[payload.user_id], comment_id)
            self._post_cache_version[post_id] = (
                self._post_cache_version.get(post_id, 0) + 1
            )

        self._cache_status_var.set("INVALIDATED")
        return CommentResponse(**record)

    def get_post_comments(
        self,
        post_id: int,
        cursor_id: int | None = None,
        sort: SortOrder = "asc",
        limit: int = 20,
        strong_consistency: bool = False,
    ) -> list[CommentResponse]:
        self._validate_pagination(sort, limit)
        version = self._get_post_version(post_id)
        cache_key = (
            f"comments:post:{post_id}:v{version}:"
            f"cursor:{cursor_id}:sort:{sort}:limit:{limit}"
        )

        def _load() -> list[CommentResponse]:
            with self._lock:
                return self._paginate_ids_locked(
                    self._post_index.get(post_id, []),
                    cursor_id=cursor_id,
                    sort=sort,
                    limit=limit,
                )

        return self._cached_read(
            cache_key, _load, strong_consistency=strong_consistency
        )

    def query_comments(
        self,
        post_id: int | None = None,
        user_id: int | None = None,
        cursor_id: int | None = None,
        sort: SortOrder = "desc",
        limit: int = 20,
        strong_consistency: bool = False,
    ) -> list[CommentResponse]:
        self._validate_pagination(sort, limit)
        self._route_read(strong_consistency=strong_consistency)
        self._cache_status_var.set("BYPASS")

        with self._lock:
            if post_id is not None and user_id is None:
                return self._paginate_ids_locked(
                    self._post_index.get(post_id, []),
                    cursor_id=cursor_id,
                    sort=sort,
                    limit=limit,
                )

            if post_id is None and user_id is not None:
                return self._paginate_ids_locked(
                    self._user_index.get(user_id, []),
                    cursor_id=cursor_id,
                    sort=sort,
                    limit=limit,
                )

            if post_id is not None and user_id is not None:
                user_ids = self._user_index.get(user_id, [])
                post_ids = self._post_index.get(post_id, [])
                if len(user_ids) <= len(post_ids):
                    id_list = [
                        cid
                        for cid in user_ids
                        if (rec := self._store.get(cid)) is not None
                        and rec["post_id"] == post_id
                        and rec["parent_comment_id"] is None
                    ]
                else:
                    id_list = [
                        cid
                        for cid in post_ids
                        if (rec := self._store.get(cid)) is not None
                        and rec["user_id"] == user_id
                        and rec["parent_comment_id"] is None
                    ]
                return self._paginate_ids_locked(
                    id_list, cursor_id=cursor_id, sort=sort, limit=limit
                )

            return self._paginate_ids_locked(
                self._all_ids, cursor_id=cursor_id, sort=sort, limit=limit
            )

    def get_comment(
        self,
        comment_id: int,
        strong_consistency: bool = False,
    ) -> CommentResponse | None:
        cache_key = f"comments:item:{comment_id}"

        def _load() -> CommentResponse | None:
            with self._lock:
                record = self._store.get(comment_id)
                return CommentResponse(**record) if record is not None else None

        return self._cached_read(
            cache_key, _load, strong_consistency=strong_consistency
        )

    def replace_comment(
        self, comment_id: int, payload: CommentReplace
    ) -> CommentResponse | None:
        self._route_write()

        with self._lock:
            record = self._store.get(comment_id)
            if record is None:
                self._cache_status_var.set("BYPASS")
                return None

            if payload.user_id != record["user_id"]:
                old_user_list = self._user_index[record["user_id"]]
                if comment_id in old_user_list:
                    old_user_list.remove(comment_id)
                self._insert_sorted(self._user_index[payload.user_id], comment_id)

            record["user_id"] = payload.user_id
            record["content"] = payload.content
            record["is_pinned"] = payload.is_pinned

            post_id = record["post_id"]
            parent_id = record["parent_comment_id"]
            if parent_id is None:
                self._post_cache_version[post_id] = (
                    self._post_cache_version.get(post_id, 0) + 1
                )
            else:
                self._reply_cache_version[parent_id] = (
                    self._reply_cache_version.get(parent_id, 0) + 1
                )

            response = CommentResponse(**record)

        self.cache.invalidate(f"comments:item:{comment_id}")
        self._cache_status_var.set("INVALIDATED")
        return response

    def patch_comment(
        self, comment_id: int, payload: CommentPatch
    ) -> CommentResponse | None:
        updates = payload.model_dump(exclude_unset=True)
        invalid_fields = updates.keys() - ALLOWED_PATCH_FIELDS
        if invalid_fields:
            raise ValueError(
                f"Fields cannot be patched directly: {sorted(invalid_fields)}"
            )

        self._route_write()

        with self._lock:
            record = self._store.get(comment_id)
            if record is None:
                self._cache_status_var.set("BYPASS")
                return None

            for field, value in updates.items():
                record[field] = value  # type: ignore[literal-required]

            post_id = record["post_id"]
            parent_id = record["parent_comment_id"]
            if parent_id is None:
                self._post_cache_version[post_id] = (
                    self._post_cache_version.get(post_id, 0) + 1
                )
            else:
                self._reply_cache_version[parent_id] = (
                    self._reply_cache_version.get(parent_id, 0) + 1
                )

            response = CommentResponse(**record)

        self.cache.invalidate(f"comments:item:{comment_id}")
        self._cache_status_var.set("INVALIDATED")
        return response

    def delete_comment(self, comment_id: int) -> bool:
        self._route_write()

        deleted_ids: list[int] = []
        with self._lock:
            root = self._store.pop(comment_id, None)
            if root is None:
                self._cache_status_var.set("BYPASS")
                return False

            deleted_ids.append(comment_id)
            self._reply_cache_version[comment_id] = (
                self._reply_cache_version.get(comment_id, 0) + 1
            )

            # Cascade tombstone removal to descendants (O(1 + K))
            queue: deque[int] = deque(self._reply_index.get(comment_id, ()))
            while queue:
                child_id = queue.popleft()
                if self._store.pop(child_id, None) is not None:
                    deleted_ids.append(child_id)
                    self._reply_cache_version[child_id] = (
                        self._reply_cache_version.get(child_id, 0) + 1
                    )
                    queue.extend(self._reply_index.get(child_id, ()))

            if root["parent_comment_id"] is None:
                post_id = root["post_id"]
                self._post_cache_version[post_id] = (
                    self._post_cache_version.get(post_id, 0) + 1
                )
            else:
                parent_id = root["parent_comment_id"]
                self._reply_cache_version[parent_id] = (
                    self._reply_cache_version.get(parent_id, 0) + 1
                )

        for cid in deleted_ids:
            self.cache.invalidate(f"comments:item:{cid}")
        self._cache_status_var.set("INVALIDATED")
        return True

    def create_reply(
        self, parent_comment_id: int, payload: CommentCreate
    ) -> CommentResponse | None:
        self._route_write()

        with self._lock:
            parent = self._store.get(parent_comment_id)
            if parent is None:
                self._cache_status_var.set("BYPASS")
                return None

            comment_id = self.id_gen.next_id()
            timestamp = self.id_gen.decode(comment_id)["Timestamp"]
            record: CommentRecord = {
                "comment_id": comment_id,
                "post_id": parent["post_id"],
                "user_id": payload.user_id,
                "content": payload.content,
                "parent_comment_id": parent_comment_id,
                "is_pinned": False,
                "created_at_ms": timestamp,
            }
            self._store[comment_id] = record
            self._insert_sorted(self._all_ids, comment_id)
            self._insert_sorted(self._reply_index[parent_comment_id], comment_id)
            self._insert_sorted(self._user_index[payload.user_id], comment_id)
            self._reply_cache_version[parent_comment_id] = (
                self._reply_cache_version.get(parent_comment_id, 0) + 1
            )

            response = CommentResponse(**record)

        self._cache_status_var.set("INVALIDATED")
        return response

    def get_replies(
        self,
        parent_comment_id: int,
        cursor_id: int | None = None,
        sort: SortOrder = "asc",
        limit: int = 20,
        strong_consistency: bool = False,
    ) -> list[CommentResponse] | None:
        self._validate_pagination(sort, limit)
        version = self._get_reply_version(parent_comment_id)
        cache_key = (
            f"comments:replies:{parent_comment_id}:v{version}:"
            f"cursor:{cursor_id}:sort:{sort}:limit:{limit}"
        )

        def _load() -> list[CommentResponse] | None:
            with self._lock:
                if parent_comment_id not in self._store:
                    return None
                return self._paginate_ids_locked(
                    self._reply_index.get(parent_comment_id, []),
                    cursor_id=cursor_id,
                    sort=sort,
                    limit=limit,
                )

        return self._cached_read(
            cache_key, _load, strong_consistency=strong_consistency
        )