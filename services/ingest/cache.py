"""Cache client abstraction with an in-memory fake cache and optional Redis adapter."""

from __future__ import annotations

from collections.abc import Callable
from fnmatch import fnmatch
import time
from typing import Any, Protocol


class CacheClient(Protocol):
    """Minimal cache interface used by ingestion and deletion cascade."""

    def get(self, key: str) -> str | None: ...

    def set(self, key: str, value: str, ex: int | None = None) -> None: ...

    def delete(self, *keys: str) -> int: ...

    def exists(self, key: str) -> bool: ...

    def delete_by_pattern(self, pattern: str) -> int: ...


class InMemoryFakeCache:
    """Thread-single-process fake Redis cache for local unit tests without Docker."""

    def __init__(self, clock: Callable[[], float] | None = None) -> None:
        self._clock = clock or time.monotonic
        self._data: dict[str, tuple[str, float | None]] = {}
        self.gets = 0
        self.sets = 0
        self.deletes = 0

    def _purge_if_expired(self, key: str) -> None:
        entry = self._data.get(key)
        if entry is None:
            return
        _, expires_at = entry
        if expires_at is not None and self._clock() >= expires_at:
            del self._data[key]

    def get(self, key: str) -> str | None:
        self.gets += 1
        self._purge_if_expired(key)
        entry = self._data.get(key)
        return entry[0] if entry is not None else None

    def set(self, key: str, value: str, ex: int | None = None) -> None:
        self.sets += 1
        expires_at = (self._clock() + ex) if ex is not None else None
        self._data[key] = (value, expires_at)

    def delete(self, *keys: str) -> int:
        removed = 0
        for key in keys:
            self._purge_if_expired(key)
            if key in self._data:
                del self._data[key]
                removed += 1
        self.deletes += removed
        return removed

    def exists(self, key: str) -> bool:
        self._purge_if_expired(key)
        return key in self._data

    def keys(self, pattern: str = "*") -> list[str]:
        now = self._clock()
        expired = [k for k, (_, exp) in self._data.items() if exp is not None and now >= exp]
        for key in expired:
            del self._data[key]
        return sorted(k for k in self._data if fnmatch(k, pattern))

    def delete_by_pattern(self, pattern: str) -> int:
        matched = self.keys(pattern)
        return self.delete(*matched) if matched else 0


class RedisCacheAdapter:
    """Thin adapter around a ``redis.Redis`` client.

    Keep cache and deletion-fence clients on *separate* Redis instances in
    production so ``allkeys-lru`` cache evictions cannot drop deletion fences.
    """

    def __init__(self, client: Any) -> None:
        self._client = client

    @classmethod
    def from_url(cls, url: str = "redis://localhost:6379/0") -> "RedisCacheAdapter":
        try:
            import redis  # type: ignore[import-not-found]
        except ImportError as exc:
            raise RuntimeError(
                "redis package is not installed; install 'redis' or use InMemoryFakeCache"
            ) from exc
        return cls(redis.Redis.from_url(url, decode_responses=True))

    def get(self, key: str) -> str | None:
        value = self._client.get(key)
        if value is None:
            return None
        return value.decode("utf-8") if isinstance(value, bytes) else str(value)

    def set(self, key: str, value: str, ex: int | None = None) -> None:
        self._client.set(key, value, ex=ex)

    def delete(self, *keys: str) -> int:
        if not keys:
            return 0
        return int(self._client.delete(*keys))

    def exists(self, key: str) -> bool:
        return bool(self._client.exists(key))

    def delete_by_pattern(self, pattern: str) -> int:
        keys = list(self._client.scan_iter(match=pattern))
        if not keys:
            return 0
        return int(self._client.delete(*keys))


def deletion_fence_key(profile_id: str) -> str:
    """Versioned key for a non-evictable profile deletion fence."""
    return f"del:fence:v1:{profile_id}"


def homepage_cache_patterns(profile_id: str) -> tuple[str, ...]:
    """Versioned cache key patterns owned by a profile."""
    return (
        f"hp:v1:*:*:*:*:{profile_id}",
        f"ft:v1:*:{profile_id}",
    )
