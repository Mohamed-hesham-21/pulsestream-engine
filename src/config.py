import json
from functools import lru_cache
from typing import Annotated, Any, Literal

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

EnvName = Literal["development", "test", "production"]
StorageBackend = Literal["memory", "postgres"]
CacheBackend = Literal["memory", "redis"]


def parse_replica_urls(entries: list[str]) -> dict[str, str]:
    """Resolve replica entries (`dsn` or `label=dsn`) into an ordered `{label: dsn}` map."""
    parsed: dict[str, str] = {}
    for idx, raw in enumerate(entries, start=1):
        entry = raw.strip()
        if "=" in entry and "://" not in entry.split("=", 1)[0]:
            label_part, dsn_part = entry.split("=", 1)
            label = label_part.strip()
            dsn = dsn_part.strip()
            if not label:
                raise ValueError(f"Replica entry {entry!r} has an empty label before '='")
            if not dsn:
                raise ValueError(f"Replica entry {entry!r} has an empty DSN after '='")
        else:
            label = f"replica-{idx}"
            dsn = entry

        if label == "primary":
            raise ValueError("Replica label 'primary' is reserved for database_primary_url")
        if label in parsed:
            raise ValueError(f"Duplicate replica label: {label!r}")
        parsed[label] = dsn
    return parsed


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    env: EnvName = "development"
    node_id: int = Field(default=1, ge=0, le=1023)
    node_label: str | None = None
    region: str = "us-east-2a"

    cors_origins: Annotated[list[str], NoDecode] = Field(
        default_factory=lambda: [
            "http://localhost:3000",
            "http://localhost:5173",
        ]
    )

    cache_ttl_seconds: float = Field(default=30.0, gt=0.0)
    cache_max_ttl_seconds: float = Field(default=300.0, gt=0.0)

    database_primary_url: str = (
        "postgresql://postgres:change_me_primary@localhost:5433/pulsestream"
    )
    database_replica_urls: Annotated[list[str], NoDecode] = Field(
        default_factory=lambda: [
            "postgresql://postgres:change_me_primary@localhost:5434/pulsestream"
        ]
    )
    redis_url: str = "redis://localhost:6379/0"

    storage_backend: StorageBackend = "memory"
    cache_backend: CacheBackend = "memory"

    enable_live_demo: bool = False
    demo_admin_token: str | None = None

    @field_validator("env", "storage_backend", "cache_backend", mode="before")
    @classmethod
    def _normalize_enum_str(cls, value: Any) -> Any:
        if isinstance(value, str):
            return value.strip().lower()
        return value

    @field_validator("node_id", mode="before")
    @classmethod
    def _validate_strict_node_id(cls, value: Any) -> Any:
        if isinstance(value, (bool, float)):
            raise ValueError("node_id must be an integer between 0 and 1023")
        if isinstance(value, str):
            stripped = value.strip()
            if not stripped:
                raise ValueError("node_id cannot be empty")
            return int(stripped, 10)
        return value

    @field_validator("node_label", "demo_admin_token", mode="before")
    @classmethod
    def _empty_str_to_none(cls, value: Any) -> Any:
        if isinstance(value, str):
            stripped = value.strip()
            return stripped or None
        return value

    @field_validator("cors_origins", "database_replica_urls", mode="before")
    @classmethod
    def _parse_csv_or_list(cls, value: Any) -> list[str]:
        if value is None:
            return []
        if isinstance(value, str):
            stripped = value.strip()
            if not stripped:
                return []
            if stripped.startswith("["):
                loaded = json.loads(stripped)
                if not isinstance(loaded, list):
                    raise ValueError("JSON setting must decode to a list of strings")
                return [str(item).strip() for item in loaded if str(item).strip()]
            return [item.strip() for item in stripped.split(",") if item.strip()]
        if isinstance(value, (list, tuple)):
            return [str(item).strip() for item in value if str(item).strip()]
        raise ValueError("Expected a comma-separated string or list of strings")

    @model_validator(mode="after")
    def _validate_invariants(self) -> "Settings":
        if self.cache_max_ttl_seconds < self.cache_ttl_seconds:
            raise ValueError("cache_max_ttl_seconds must be >= cache_ttl_seconds")
        parse_replica_urls(self.database_replica_urls)
        return self

    @property
    def replica_dsn_map(self) -> dict[str, str]:
        return parse_replica_urls(self.database_replica_urls)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
