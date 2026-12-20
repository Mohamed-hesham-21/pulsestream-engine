import threading
import time
from collections.abc import Callable
from typing import Any, Literal

class DatabaseUnavailableError(RuntimeError):
    """Raised when no healthy database node can serve the requested operation."""

class DatabaseRouter:
    def __init__(
        self,
        primary_dsn: str,
        standby_dsn: str | None = None,
        replica_dsns: list[str] | None = None,
        fallback_to_primary: bool = True,
    ) -> None:
        if not primary_dsn or not isinstance(primary_dsn, str):
            raise ValueError("primary_dsn is required")

        self._lock = threading.Lock()
        self.primary: str = primary_dsn
        self.standby: str | None = standby_dsn
        self.replicas: list[str] = list(replica_dsns) if replica_dsns is not None else []
        self.down_replicas: set[str] = set()
        self.primary_down: bool = False
        self.fallback_to_primary: bool = fallback_to_primary
        self._rr_index: int = 0

        self.stats: dict[str, int] = {
            "writes": 0,
            "strong_reads": 0,
            "replica_reads": 0,
            "fallback_reads": 0,
            "failovers": 0,
        }

    def get_connection(
        self,
        operation: Literal["READ", "WRITE"],
        strong_consistency: bool = False,
    ) -> str:
        if operation not in ("READ", "WRITE"):
            raise ValueError(f"Unsupported operation: {operation!r}")

        with self._lock:
            read_strong = operation == "READ" and strong_consistency

            if operation == "WRITE" or read_strong:
                if self.primary_down:
                    raise DatabaseUnavailableError(
                        f"Cannot execute {operation} while primary database is down"
                    )
                if operation == "WRITE":
                    self.stats["writes"] += 1
                else:
                    self.stats["strong_reads"] += 1
                return self.primary

            healthy = [
                replica
                for replica in self.replicas
                if replica not in self.down_replicas and replica != self.primary
            ]

            if healthy:
                chosen = healthy[self._rr_index % len(healthy)]
                self._rr_index += 1
                self.stats["replica_reads"] += 1
                return chosen

            if self.fallback_to_primary and not self.primary_down:
                self.stats["fallback_reads"] += 1
                return self.primary

            raise DatabaseUnavailableError("All database nodes are down")

    def failover_to_standby(self) -> str:
        with self._lock:
            if self.standby is None:
                self.primary_down = True
                raise DatabaseUnavailableError("No standby node available")

            promoted = self.standby
            self.primary = promoted
            self.standby = None
            self.primary_down = False
            self.replicas = [r for r in self.replicas if r != promoted]
            self.down_replicas.discard(promoted)
            self.stats["failovers"] += 1
            return self.primary

    def set_standby(self, standby_dsn: str | None) -> None:
        with self._lock:
            if standby_dsn is not None and (
                not isinstance(standby_dsn, str) or not standby_dsn.strip()
            ):
                raise ValueError("standby_dsn must be a non-empty string or None")
            if standby_dsn == self.primary:
                raise ValueError("Standby cannot be the same as the active primary")

            self.standby = standby_dsn
            if standby_dsn is not None:
                self.replicas = [r for r in self.replicas if r != standby_dsn]
                self.down_replicas.discard(standby_dsn)

    def rejoin_as_replica(self, dsn: str, mark_down: bool = False) -> None:
        """Safely re-attach a recovered node (e.g., an old primary) as a read replica."""
        with self._lock:
            if dsn == self.primary:
                raise ValueError(
                    "Cannot demote active primary to replica without promoting another node"
                )
            if dsn == self.standby:
                self.standby = None
            if dsn not in self.replicas:
                self.replicas.append(dsn)
            if mark_down:
                self.down_replicas.add(dsn)
            else:
                self.down_replicas.discard(dsn)

    def add_replica(self, replica_dsn: str) -> None:
        with self._lock:
            if not replica_dsn or not isinstance(replica_dsn, str):
                raise ValueError("replica_dsn is required")
            if replica_dsn == self.primary:
                raise ValueError("Cannot add active primary as a read replica")
            if replica_dsn not in self.replicas:
                self.replicas.append(replica_dsn)
            self.down_replicas.discard(replica_dsn)

    def mark_replica_down(self, replica_dsn: str) -> None:
        with self._lock:
            if replica_dsn not in self.replicas:
                raise ValueError("Replica not found")
            if replica_dsn in self.down_replicas:
                raise ValueError("Replica already down")
            self.down_replicas.add(replica_dsn)

    def heal_replica(self, replica_dsn: str) -> None:
        with self._lock:
            if replica_dsn not in self.replicas:
                raise ValueError("Replica not found")
            if replica_dsn not in self.down_replicas:
                raise ValueError("Replica already healed")
            self.down_replicas.discard(replica_dsn)


class CacheAsideCoordinator:
    def __init__(self, default_ttl: float = 30.0) -> None:
        if default_ttl <= 0:
            raise ValueError("TTL must be positive")
        self.default_ttl: float = default_ttl
        self._lock = threading.Lock()
        self._store: dict[str, tuple[Any, float]] = {}  # key -> (value, expires_at)
        self.hits: int = 0
        self.misses: int = 0

    @staticmethod
    def _is_expired(expires_at: float) -> bool:
        return time.monotonic() >= expires_at

    def _resolve_ttl(self, ttl: float | None) -> float:
        effective_ttl = self.default_ttl if ttl is None else ttl
        if effective_ttl <= 0:
            raise ValueError("TTL must be positive")
        return effective_ttl

    @property
    def hit_ratio(self) -> float:
        total = self.hits + self.misses
        return 0.0 if total == 0 else self.hits / total

    def get_or_set(
        self,
        key: str,
        loader_fn: Callable[[], Any],
        ttl: float | None = None,
    ) -> Any:
        effective_ttl = self._resolve_ttl(ttl)

        with self._lock:
            entry = self._store.get(key)
            if entry is not None:
                value, expires_at = entry
                if not self._is_expired(expires_at):
                    self.hits += 1
                    self._store[key] = (value, time.monotonic() + effective_ttl)
                    return value
                self._store.pop(key, None)
            self.misses += 1

        value = loader_fn()

        with self._lock:
            self._store[key] = (value, time.monotonic() + effective_ttl)
            return value

    def set(self, key: str, value: Any, ttl: float | None = None) -> None:
        effective_ttl = self._resolve_ttl(ttl)
        with self._lock:
            self._store[key] = (value, time.monotonic() + effective_ttl)

    
    def invalidate(self, key: str) -> bool:
        with self._lock:
            return self._store.pop(key, None) is not None

    def invalidate_prefix(self, prefix: str) -> int:
        with self._lock:
            matching_keys = [key for key in self._store if key.startswith(prefix)]
            for key in matching_keys:
                self._store.pop(key, None)
            return len(matching_keys)